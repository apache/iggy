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

//! Key-value options of streams, topics, and users: set at creation, changed
//! later with an `UpdateResource` patch.
//!
//! Options reuse the typed [`HeaderKey`] / [`HeaderValue`] machinery from
//! message user headers. The map MUST stay a `BTreeMap`: metadata snapshots
//! require deterministic ordering across replicas, and a hash map would make
//! snapshot bytes diverge per replica.
//!
//! # SDK parity
//!
//! Every SDK sends catalog keys through typed create and update options, names
//! resets with a typed key enum, reads both option blocks back and asks the
//! server which keys it accepts with `describe_options`. A key newer than the
//! build travels through the raw escape hatch, string-keyed entries and reset
//! names that only server admission judges:
//!
//! | SDK    | Typed options                                           | Raw entries and resets          |
//! |--------|---------------------------------------------------------|---------------------------------|
//! | Rust   | `StreamCreateOptions`, `TopicUpdateOptions` and kin     | `raw`, `raw_reset`              |
//! | Node   | `StreamOptions`, `UpdateTopic` and kin                  | `options`, `rawReset`           |
//! | Python | `StreamOptions`, `TopicOptions`, `update_*` keywords    | `raw` or `options`, `raw_reset` |
//! | Go     | `StreamOptions`, `TopicUpdate` and kin                  | `Raw` or `Options`, `RawReset`  |
//! | Java   | `StreamOptions`, `TopicUpdate` and kin                  | `raw`, `rawReset`               |
//! | C#     | `StreamOptions`, `TopicUpdate` and kin                  | `Options`, `RawReset`           |
//! | C++    | `StreamCreateOptions`, `TopicUpdateOptions` and kin     | `SetRawEntries()`, `RawReset()` |
//! | Swift  | `StreamCreateOptions`, `TopicUpdateOptions` and kin     | `raw`, `rawReset`               |
//! | PHP    | named arguments of `createTopic`, `updateTopic` and kin | `$raw`, `$raw_reset`            |
//!
//! REST carries each value as reversible text with its kind, so an HTTP reader
//! rebuilds the value a binary reader gets. It reports both provenances in one
//! map with a per-entry flag, which each SDK splits into the two maps its
//! binary path produces.
//!
//! The byte layout of every option-carrying request and response is pinned by
//! the `resource_options.json` fixture, which Rust and all eight foreign SDKs
//! assert independently, so a new encoder has a fixture to match rather than
//! a description to interpret.

mod catalog;
mod codec;
mod durability;
mod geo_mode;
mod key;
mod partition_resize_policy;
pub mod resource_options_json;
pub mod topic_option_keys;
mod topic_type;

pub use catalog::{
    AdmittedOptions, CATALOG, OPTION_FLAG_CRITICAL, OPTION_FLAG_READ_ONLY, OPTION_FLAG_RESETTABLE,
    OPTION_FLAG_SECRET, OPTION_FLAG_UPDATABLE, OptionAdmissionContext, OptionColumns,
    OptionDefault, OptionDescriptor, OptionMutability, OptionOperation, OptionStorage,
    OptionVisibility, StreamEncryptionSource, admit, canonical_value, check_critical_options,
    critical_keys_marker, derived_defaults, descriptors_for, drop_options_fixed_by_type,
    fix_options_by_mode, project_shadow_origin, project_shadow_topic, public_options,
    stream_key_from_entry, stream_wrap_set,
};
pub use codec::OptionValueCodec;
pub use durability::Durability;
pub use geo_mode::{
    GeoMode, LINK_GROUP_PREFIX, is_link_group_name, link_group_name, link_group_origin,
};
pub use key::OptionKey;
pub use partition_resize_policy::PartitionResizePolicy;
pub use topic_type::TopicType;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Formatter};
use std::str::FromStr;
use std::time::Duration;

use bytes::Bytes;
use iggy_binary_protocol::requests::system::{MAX_RESET_KEYS, WireResetKeys};
use iggy_binary_protocol::{WireName, WireOptions, WireUserHeaderEntry};
use secrecy::zeroize::Zeroize;
use serde::{Deserialize, Serialize};

use self::catalog::critical_wrap_set;
use crate::http::options::{OptionInputValue, OptionsUpdate, RESET_FIELD};
use crate::types::compression::compression_algorithm::CompressionAlgorithm;
use crate::types::message::{HeaderKey, HeaderKind, HeaderValue};
use crate::utils::stream_key::{StreamEncryptionKey, WrapSet};
use crate::{IggyByteSize, IggyDuration, IggyError, IggyExpiry, MaxTopicSize, UserStatus};

/// A single resolved option entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptionValue {
    /// The effective value, resolved by the admitting primary at creation.
    pub value: HeaderValue,
    /// Whether the client explicitly sent this key. Derived entries
    /// (`explicit == false`) were filled from server defaults at admission
    /// and would have resolved differently under other server configs.
    pub explicit: bool,
}

/// Which provenance classes an encoded options block carries.
///
/// Responses split a resource's options into two blocks so `GetTopic` can say
/// which values the client chose and which admission filled in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionsProvenance {
    /// Every entry, whatever its provenance.
    All,
    /// Only the keys the client sent.
    Explicit,
    /// Only the keys admission resolved from server defaults.
    Derived,
}

impl OptionValue {
    /// Whether this entry belongs in a block encoded for `provenance`.
    #[must_use]
    pub const fn matches(&self, provenance: OptionsProvenance) -> bool {
        match provenance {
            OptionsProvenance::All => true,
            OptionsProvenance::Explicit => self.explicit,
            OptionsProvenance::Derived => !self.explicit,
        }
    }

    /// An entry that the client sent.
    #[must_use]
    pub const fn explicit(value: HeaderValue) -> Self {
        Self {
            value,
            explicit: true,
        }
    }

    /// An entry that admission filled from a default.
    #[must_use]
    pub const fn derived(value: HeaderValue) -> Self {
        Self {
            value,
            explicit: false,
        }
    }

    /// Zero the value's bytes when this is their only handle, for a value that
    /// may be a secret. Shared bytes are left to their other owners.
    pub fn erase(self) {
        let bytes = self.value.value();
        drop(self);
        erase_buffer(bytes);
    }
}

/// Options attached to a stream, topic, or user, keyed by option name.
pub type ResourceOptions = BTreeMap<HeaderKey, OptionValue>;

/// Values an absent topic option resolves to at admission.
///
/// These defaults are fixed by the option catalog, not server configuration.
/// Values the client omits are resolved at admission and persisted as derived
/// entries, so `GetTopic` reports the effective values and their provenance.
pub const DEFAULT_PARTITIONS_COUNT: u32 = 1;
/// `MaxTopicSize::Unlimited` (was `[topic] max_size = "unlimited"`).
pub const DEFAULT_MAX_TOPIC_SIZE: u64 = u64::MAX;
/// `IggyExpiry::NeverExpire` (was `[topic] message_expiry = "none"`).
pub const DEFAULT_MESSAGE_EXPIRY: u64 = u64::MAX;
/// 1 GiB.
pub const DEFAULT_SEGMENT_SIZE: u64 = 1024 * 1024 * 1024;
/// Was `[partition] messages_required_to_save = 1024`.
pub const DEFAULT_MESSAGES_REQUIRED_TO_SAVE: u32 = 1024;
/// Preallocation is opt-in.
///
/// Each owned partition requests `segment_size` bytes when opening a segment.
/// Linux uses `FALLOC_FL_KEEP_SIZE` to reserve extents without extending the
/// logical file. Unsupported or failed reservations fall back to ordinary
/// allocation with a warning.
pub const DEFAULT_PREALLOCATE_SEGMENTS: bool = false;
/// 1 MiB (was `[partition] size_of_messages_required_to_save`).
pub const DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE: u64 = 1024 * 1024;
/// `IggyExpiry::NeverExpire`: segments roll by size alone.
pub const DEFAULT_SEGMENT_MAX_AGE: u64 = u64::MAX;
/// Tiered storage is opt-in: a topic keeps its segments on local disk.
pub const DEFAULT_TIERED_STORAGE: bool = false;
/// One day, in microseconds.
pub const DEFAULT_LOCAL_RETENTION_AGE: u64 = 24 * 60 * 60 * 1_000_000;
/// Unlimited: only the age bounds what stays on local disk.
pub const DEFAULT_LOCAL_RETENTION_SIZE: u64 = u64::MAX;
/// Ten minutes, in microseconds. Every segment costs uploads, a floor command
/// and an eviction once tiered, so this caps one partition at 144 a day.
pub const MIN_SEGMENT_MAX_AGE: u64 = 10 * 60 * 1_000_000;

/// The longest `fresh_upload_interval`, of the server and of a geo topic. A
/// producer waits out the interval before its messages are stored, so a
/// longer one would only answer late.
pub const FRESH_UPLOAD_INTERVAL_MAX: Duration = Duration::from_secs(10);

/// The longest `consumer_offset_upload_interval`, of the server and of a geo
/// topic. A store of a busy log waits up to the interval before its answer, so
/// a longer one only answers late.
pub const CONSUMER_OFFSET_UPLOAD_INTERVAL_MAX: Duration = Duration::from_secs(1);

/// The shortest `long_term_rewrite_max_interval`, of the server and of a geo
/// topic.
///
/// It is the shortest wait between two rewrites of a partition, as its
/// manifest is stored at most once a second and a rewrite more often publishes
/// nothing sooner.
pub const LONG_TERM_REWRITE_MAX_INTERVAL_MIN: Duration = Duration::from_secs(1);

/// The smallest `read_cache_block_size` of a node: the smallest piece a poll
/// reads from the object store. Mirrors `partitions::DISK_POLL_CHUNK_MIN`.
pub const READ_CACHE_BLOCK_SIZE_MIN: u64 = 64 * 1024;

/// What `read_ahead` is at most, as a part of `read_cache_size`: one in this
/// many. Bytes that readahead fetched wait for their reader in that part of
/// the cache. Mirrors `iggy_object_store::AHEAD_SHARE`.
pub const READ_AHEAD_CACHE_SHARE: u64 = 8;

/// The fewest blocks of `read_cache_block_size` that a `read_ahead` other
/// than zero holds: the blocks of the first readahead in front of a reader.
/// Mirrors `partitions::READ_AHEAD_START_BLOCKS`.
pub const READ_AHEAD_BLOCKS_MIN: u64 = 2;

/// The smallest `read_cache_size` of a topic other than zero: the smallest
/// read cache a node with the smallest blocks may have.
///
/// A topic cannot know the block size of each node, so a node with larger
/// blocks keeps nothing for a partition whose share is under
/// [`READ_AHEAD_CACHE_SHARE`] of its blocks.
pub const TOPIC_READ_CACHE_SIZE_MIN: u64 = READ_AHEAD_CACHE_SHARE * READ_CACHE_BLOCK_SIZE_MIN;

/// The smallest `read_ahead` of a topic other than zero, the first readahead
/// on a node with the smallest blocks.
pub const TOPIC_READ_AHEAD_MIN: u64 = READ_AHEAD_BLOCKS_MIN * READ_CACHE_BLOCK_SIZE_MIN;

/// Largest partition group consensus supports.
pub const MAX_REPLICATION_FACTOR: u32 = 32;

/// Ceiling for `size_of_messages_required_to_save`.
///
/// A threshold above the largest a segment may be can never trip, so every
/// committed message would sit in the journal until its segment rotates, and a
/// crash does not preserve the journal. These two thresholds used to be
/// operator-only config; anyone holding `create_topic` can set them now, so the
/// ceilings are enforced at admission. Mirrors
/// `configs::validators::SEGMENT_MAX_SIZE_BYTES`, which lives in the crate that
/// depends on this one.
pub const MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE: u64 = 1024 * 1024 * 1024;

/// Ceiling for `messages_required_to_save`, derived from the byte ceiling: a
/// segment that large cannot hold more messages than this, because a message
/// costs at least its header on disk.
pub const MAX_MESSAGES_REQUIRED_TO_SAVE: u32 = 16 * 1024 * 1024;

/// Smallest per-topic segment size.
///
/// Segments far below the shipped default explode the per-partition segment
/// count, which state transfer bounds via its manifest entry cap; a partition
/// that crosses it becomes unservable for transfer, so the floor is enforced
/// at admission.
pub const MIN_TOPIC_SEGMENT_SIZE: u64 = 1024 * 1024;

/// Largest per-topic `segment_size` a node admits.
///
/// The ceiling used to be computed per node as the smaller of the global
/// segment maximum and `transfer_artifact_bytes_max - max_message_size` (a
/// received segment artifact can be one whole batch past the cap, and an
/// artifact ceiling below that livelocks a partition's rejoin). Config
/// validation now refuses boot unless that subtraction is at least the segment
/// maximum, so the minimum is always the maximum and the per-node expression was
/// dead. Mirrors `configs::validators::SEGMENT_MAX_SIZE_BYTES`, which lives in
/// the crate that depends on this one and pins the two together in a test.
pub const MAX_TOPIC_SEGMENT_SIZE: u64 = 1024 * 1024 * 1024;

/// Ceiling on what one `preallocate_segments` topic may reserve when created:
/// `segment_size * partitions_count`.
///
/// The reservation runs inline on the shard thread - once per partition as
/// segments rotate, and again for every owned partition at boot - and
/// `FALLOC_FL_KEEP_SIZE` makes it real disk rather than a sparse hole. Without a
/// cap, one create at the 1 GiB default segment size and the maximum partition
/// count reserves a terabyte before a single message arrives.
pub const MAX_PREALLOCATED_TOPIC_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// Validate what a preallocating topic would reserve at admission.
///
/// `segment_size_bytes` is the topic's resolved segment size. Callers skip this
/// for a topic whose effective `preallocate_segments` is false: nothing is
/// reserved up front there, so the product does not bound anything.
///
/// # Errors
///
/// Returns `IggyError::InvalidOptionValue("preallocate_segments")` when the
/// reservation would exceed [`MAX_PREALLOCATED_TOPIC_BYTES`].
pub fn validate_preallocated_topic_bytes(
    segment_size_bytes: u64,
    partitions_count: u32,
) -> Result<(), IggyError> {
    let reserved = segment_size_bytes.saturating_mul(u64::from(partitions_count));
    if reserved > MAX_PREALLOCATED_TOPIC_BYTES {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::PREALLOCATE_SEGMENTS.to_string(),
        ));
    }
    Ok(())
}

/// Refuse an age roll on a topic that preallocates its segments.
/// Preallocation reserves a full `segment_size` per segment, so every small
/// segment the age roll seals would pin that much space.
///
/// # Errors
///
/// Returns `IggyError::InvalidOptionValue("segment_max_age")` when `runtime`
/// rolls by age and preallocates.
pub fn validate_segment_max_age(runtime: TopicRuntimeOptions) -> Result<(), IggyError> {
    if runtime.effective_segment_max_age().is_some() && runtime.preallocate_segments == Some(true) {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::SEGMENT_MAX_AGE.to_string(),
        ));
    }
    Ok(())
}

/// Refuse a local retention that keeps more on disk than the topic keeps at
/// all.
///
/// Only a value the client sent is refused: a default yields to the topic's
/// own retention when [`TopicResolvedOptions`] resolves it.
///
/// `stored` is the topic's whole map, explicit and derived entries alike.
///
/// # Errors
///
/// `InvalidOptionValue` naming `local_retention_age` when it is explicit and
/// above a finite `message_expiry`, or `local_retention_size` when it is
/// explicit and above a finite `max_topic_size`.
pub fn validate_local_retention(stored: &ResourceOptions) -> Result<(), IggyError> {
    let is_explicit = |key: OptionKey| {
        stored
            .get(&HeaderKey::from(key))
            .is_some_and(|option| option.explicit)
    };
    let parsed = TopicCreateOptions::from_resource_options(stored);
    if is_explicit(OptionKey::LocalRetentionAge)
        && let Some(local) = parsed.local_retention_age
        && expiry_micros(local) > expiry_micros(TopicResolvedOptions::message_expiry_of(&parsed))
    {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::LOCAL_RETENTION_AGE.to_string(),
        ));
    }
    if is_explicit(OptionKey::LocalRetentionSize)
        && let Some(local) = parsed.local_retention_size
        && size_bytes(local) > size_bytes(TopicResolvedOptions::max_topic_size_of(&parsed))
    {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::LOCAL_RETENTION_SIZE.to_string(),
        ));
    }
    Ok(())
}

/// Refuse a topic's readahead that does not fit the part of its read cache
/// that holds what readahead fetched.
///
/// Only a pair the topic sets is judged: a node's own settings passed its
/// config checks, and a topic that sets one key cannot know the other on each
/// node.
///
/// `stored` is the topic's whole map, as the topic would store it.
///
/// # Errors
///
/// `InvalidOptionValue` naming `read_ahead` when both keys are set,
/// `read_cache_size` is not zero, and `read_ahead` is above one part in
/// [`READ_AHEAD_CACHE_SHARE`] of it.
pub fn validate_read_cache(stored: &ResourceOptions) -> Result<(), IggyError> {
    let read_cache = TopicCreateOptions::from_resource_options(stored).read_cache;
    if let (Some(size), Some(read_ahead)) = (read_cache.size, read_cache.read_ahead)
        && size.as_bytes_u64() > 0
        && read_ahead.as_bytes_u64() > size.as_bytes_u64() / READ_AHEAD_CACHE_SHARE
    {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::READ_AHEAD.to_string(),
        ));
    }
    Ok(())
}

/// Admit a request that turns tiered storage on only in a cluster whose every
/// member can tier topics.
///
/// A tiered topic's partitions can land on any member, and one that cannot
/// reach the object store would keep its copy untiered.
///
/// `explicit` holds the keys the request sets. `cluster_ready` is the metadata
/// primary's verdict on the whole cluster, so only the primary can rule here.
///
/// # Errors
///
/// `FeatureUnavailable` when `explicit` sets `tiered_storage` to true and
/// `cluster_ready` is false.
pub fn admit_tiered_storage(
    explicit: &ResourceOptions,
    cluster_ready: bool,
) -> Result<(), IggyError> {
    if !cluster_ready
        && TopicCreateOptions::from_resource_options(explicit).tiered_storage == Some(true)
    {
        return Err(IggyError::FeatureUnavailable);
    }
    Ok(())
}

/// Refuse a create that gives a topic a setting its type cannot have.
///
/// Only a geo topic has a mode, the durations of [`GeoTopicDurations`] and the
/// `grow_only` resize policy. A geo topic in the `geo` or `geo_tiered` mode
/// moves its messages to the object store on its own write path, so it cannot
/// also tier its local segments. One in the `geo_link` mode is a local log
/// that tiers or not, as a normal topic does. The partitions
/// of a geo topic in any mode can be added and never deleted.
///
/// `explicit` holds the keys the request sets. The rules read the request
/// alone, so the edge and the metadata primary give the same verdict.
///
/// # Errors
///
/// `InvalidOptionValue` naming `geo_mode`, the first duration it sets, or
/// `partition_resize_policy` when it asks for `grow_only`, when `explicit`
/// does not make the topic geo. For a geo topic, `InvalidOptionValue` naming
/// `tiered_storage` when `explicit` turns it on in a mode that does not tier
/// local segments, and naming `partition_resize_policy` when `explicit` sets a policy other than
/// `grow_only`.
pub fn validate_geo_topic(explicit: &ResourceOptions) -> Result<(), IggyError> {
    let parsed = TopicCreateOptions::from_resource_options(explicit);
    let refused = if !parsed.is_geo() {
        parsed
            .geo_mode
            .map(|_| topic_option_keys::GEO_MODE)
            .or_else(|| parsed.geo_durations.keys().next().map(<&str>::from))
            .or_else(|| {
                (parsed.partition_resize_policy == Some(PartitionResizePolicy::GrowOnly))
                    .then_some(topic_option_keys::PARTITION_RESIZE_POLICY)
            })
    } else if parsed.tiered_storage == Some(true)
        && !parsed.resolved_geo_mode().is_some_and(GeoMode::may_tier)
    {
        Some(topic_option_keys::TIERED_STORAGE)
    } else if parsed
        .partition_resize_policy
        .is_some_and(|policy| policy != PartitionResizePolicy::GrowOnly)
    {
        Some(topic_option_keys::PARTITION_RESIZE_POLICY)
    } else {
        None
    };
    refused.map_or(Ok(()), |key| {
        Err(IggyError::InvalidOptionValue(key.to_owned()))
    })
}

/// What the metadata primary knows of its cluster when it admits the create
/// of a geo topic.
///
/// Every node of a cluster runs the same `[tiered_storage]` and `[geo]`
/// sections, so the primary's own answer stands for all of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GeoTopicAdmission {
    /// Whether every member of the cluster can tier topics: each passed the
    /// identity check of the cluster's own store.
    pub cluster_ready: bool,
    /// Whether the cluster has a name among the datacenters, `[geo] origin`.
    pub has_origin: bool,
}

/// Admit a request that creates a geo topic only in a cluster that can serve
/// its mode.
///
/// The `geo` and `geo_tiered` modes need a cluster whose every member can
/// tier topics. A geo topic's partitions can land on any member, and each of
/// them writes the topic's messages to the object store. A `geo_link` topic
/// needs that only to tier, which [`admit_tiered_storage`] rules on.
///
/// A `geo_link` topic also needs the cluster's origin. A peer names the
/// shadow of the topic after it and checks it against the cluster it
/// dialled, so without one no peer could ever link the topic.
///
/// `explicit` holds the keys the request sets. `cluster` is the metadata
/// primary's verdict on the whole cluster, so only the primary can rule here,
/// and the refusal reaches the client as a reply. The node that took the
/// request has already ruled on the origin with its own setting, see
/// [`admit_geo_link_origin`].
///
/// # Errors
///
/// `FeatureUnavailable` when `explicit` asks for a geo topic in another mode
/// than `geo_link` while `cluster.cluster_ready` is false. `InvalidConfiguration` when `explicit`
/// asks for a `geo_link` topic in a cluster without an origin.
pub fn admit_geo_topic(
    explicit: &ResourceOptions,
    cluster: GeoTopicAdmission,
) -> Result<(), IggyError> {
    let parsed = TopicCreateOptions::from_resource_options(explicit);
    if !parsed.is_geo() {
        return Ok(());
    }
    admit_geo_link_origin(explicit, cluster.has_origin)?;
    let needs_store = !parsed.resolved_geo_mode().is_some_and(GeoMode::may_tier);
    if needs_store && !cluster.cluster_ready {
        return Err(IggyError::FeatureUnavailable);
    }
    Ok(())
}

/// Refuse an update that changes the mode of a topic other than as
/// [`GeoMode::may_switch_to`] allows.
///
/// `stored` holds the topic's options and `patched` the ones the update would
/// leave. A switch leaves the durability alone: every geo mode runs
/// [`GeoMode::DURABILITY`].
///
/// The rule reads the two maps alone, so the edge and the apply of the
/// update give the same verdict.
///
/// # Errors
///
/// `InvalidOptionValue` naming `geo_mode` when `patched` names a mode on a
/// topic that is not geo, or a mode that the stored one may not switch to.
pub fn validate_geo_mode_switch(
    stored: &ResourceOptions,
    patched: &ResourceOptions,
) -> Result<(), IggyError> {
    let before = TopicCreateOptions::from_resource_options(stored);
    let after = TopicCreateOptions::from_resource_options(patched);
    let allowed = match before.resolved_geo_mode() {
        Some(from) => from.may_switch_to(after.geo_mode.unwrap_or_default()),
        None => after.geo_mode.is_none(),
    };
    if allowed {
        Ok(())
    } else {
        Err(IggyError::InvalidOptionValue(
            topic_option_keys::GEO_MODE.to_owned(),
        ))
    }
}

/// Admit a request that creates a `geo_link` topic only on a node that sets
/// `[geo] origin`.
///
/// The origin is a setting that every node of a cluster shares, so the node
/// that takes the request rules on it with its own, before the request
/// reaches the metadata primary. The primary rules again with its own in
/// [`admit_geo_topic`].
///
/// # Errors
///
/// `InvalidConfiguration` when `explicit` asks for a `geo_link` topic and
/// `has_origin` is false.
pub fn admit_geo_link_origin(
    explicit: &ResourceOptions,
    has_origin: bool,
) -> Result<(), IggyError> {
    let parsed = TopicCreateOptions::from_resource_options(explicit);
    if parsed.resolved_geo_mode().is_some_and(GeoMode::is_link) && !has_origin {
        return Err(IggyError::InvalidConfiguration);
    }
    Ok(())
}

/// Microseconds, with both sentinels as no limit: a resolved value is never
/// `ServerDefault`, and an unresolved one bounds nothing.
const fn expiry_micros(expiry: IggyExpiry) -> u64 {
    match expiry {
        IggyExpiry::ExpireDuration(duration) => duration.as_micros(),
        IggyExpiry::ServerDefault | IggyExpiry::NeverExpire => u64::MAX,
    }
}

/// Bytes, with both sentinels as no limit, as [`expiry_micros`] does.
const fn size_bytes(size: MaxTopicSize) -> u64 {
    match size {
        MaxTopicSize::Custom(size) => size.as_bytes_u64(),
        MaxTopicSize::ServerDefault | MaxTopicSize::Unlimited => u64::MAX,
    }
}

/// Validate an explicit per-topic `segment_size` against its bounds.
///
/// Admission uses [`MAX_TOPIC_SEGMENT_SIZE`] as `ceiling`. Server startup
/// separately validates that state-transfer budgets can hold a segment at
/// that ceiling plus one whole batch of overshoot.
///
/// # Errors
///
/// Returns `IggyError::InvalidOptionValue("segment_size")` when the value is
/// below [`MIN_TOPIC_SEGMENT_SIZE`], above `ceiling`, or not a 512-byte
/// multiple.
pub fn validate_topic_segment_size(size_bytes: u64, ceiling: u64) -> Result<(), IggyError> {
    if size_bytes < MIN_TOPIC_SEGMENT_SIZE
        || size_bytes > ceiling
        || !size_bytes.is_multiple_of(512)
    {
        return Err(IggyError::InvalidOptionValue(
            topic_option_keys::SEGMENT_SIZE.to_string(),
        ));
    }
    Ok(())
}

/// Zero every value of `options` this map holds the only handle to, for a map
/// that may hold a secret value. A value another handle shares is left to it.
pub fn erase_options(options: ResourceOptions) {
    options.into_values().for_each(OptionValue::erase);
}

/// Zero `buffer` when this is its only handle, for a buffer that may hold a
/// secret. A shared buffer is left to its other owners.
pub fn erase_buffer(buffer: Bytes) {
    if let Ok(mut owned) = buffer.try_into_mut() {
        owned.as_mut().zeroize();
    }
}

/// Resource whose option catalog `DescribeOptions` serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionsScope {
    /// The options of a topic.
    Topic,
    /// The options of a stream.
    Stream,
    /// The options of a user.
    User,
}

impl OptionsScope {
    /// The scope's code on the wire: 1 topic, 2 stream, 3 user.
    #[must_use]
    pub const fn as_code(&self) -> u8 {
        match self {
            Self::Topic => 1,
            Self::Stream => 2,
            Self::User => 3,
        }
    }

    /// # Errors
    ///
    /// Returns `IggyError::InvalidCommand` for an unknown scope code.
    pub const fn from_code(code: u8) -> Result<Self, IggyError> {
        match code {
            1 => Ok(Self::Topic),
            2 => Ok(Self::Stream),
            3 => Ok(Self::User),
            _ => Err(IggyError::InvalidCommand),
        }
    }
}

impl std::fmt::Display for OptionsScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Topic => write!(f, "topic"),
            Self::Stream => write!(f, "stream"),
            Self::User => write!(f, "user"),
        }
    }
}

impl FromStr for OptionsScope {
    type Err = IggyError;

    fn from_str(scope: &str) -> Result<Self, Self::Err> {
        match scope {
            "topic" => Ok(Self::Topic),
            "stream" => Ok(Self::Stream),
            "user" => Ok(Self::User),
            _ => Err(IggyError::InvalidCommand),
        }
    }
}

/// One entry of a resource's option catalog, as served by `DescribeOptions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one flag of a DescribeOptions entry"
)]
pub struct OptionSpec {
    /// Option key accepted by the create command.
    pub key: String,
    /// Canonical kind for this key: what the server encodes its default under,
    /// and what a value set at CREATE is stored as whatever kind the client sent
    /// it as. Create admission re-encodes the block from its own parse, so a
    /// `--set segment_size=128MiB` string lands as a `Uint64`.
    ///
    /// Updates canonicalize the same way.
    pub kind: HeaderKind,
    /// An update may set the key.
    #[serde(default)]
    pub updatable: bool,
    /// An update may reset the key to its default.
    #[serde(default)]
    pub resettable: bool,
    /// Write-only: accepted, never returned.
    #[serde(default)]
    pub secret: bool,
    /// Computed by the server and returned on reads, never accepted.
    #[serde(default)]
    pub read_only: bool,
    /// A node that does not understand the key must not serve the resource.
    #[serde(default)]
    pub critical: bool,
    /// The key's default in `kind`'s encoding; empty when the key has no
    /// default. A build constant for every key but `replication_factor`, which
    /// reports what the answering node's `[cluster] default_replication_factor`
    /// resolves to.
    #[serde(default)]
    pub default_value: Vec<u8>,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
}

/// Longest key echoed back in an option error. A rejected key is attacker-sized
/// by definition, and over HTTP the error text rides the response body back to
/// the client.
///
/// Binary transports carry only the error code, so a TCP, QUIC or WebSocket
/// client rebuilds [`IggyError::UnsupportedOptionKey`] with an empty string and
/// never sees which key was refused. `DescribeOptions` is the discovery path
/// there - see the note on that variant.
const ERROR_KEY_PREVIEW_LEN: usize = 64;

#[expect(
    clippy::redundant_pub_crate,
    reason = "a glob re-export in lib.rs would make the item public"
)]
pub(crate) fn key_preview(key: &str) -> String {
    key.chars().take(ERROR_KEY_PREVIEW_LEN).collect()
}

/// Reset names in wire form.
///
/// # Errors
///
/// `UnsupportedOptionKey` for a name no option can have, and for a list longer
/// than the wire carries, naming one of its names outside the catalog.
#[expect(
    clippy::redundant_pub_crate,
    reason = "a glob re-export in lib.rs would make the item public"
)]
pub(crate) fn wire_reset_names<'a>(
    names: impl Iterator<Item = &'a str>,
) -> Result<WireResetKeys, IggyError> {
    let reset = names
        .map(|name| {
            WireName::new(name).map_err(|_| IggyError::UnsupportedOptionKey(key_preview(name)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if reset.len() > MAX_RESET_KEYS {
        // The catalog is far smaller than the limit, so such a list always
        // names a key admission would refuse first.
        return Err(reset
            .iter()
            .find(|name| OptionKey::from_str(name.as_str()).is_err())
            .map_or(IggyError::InvalidCommand, |name| {
                IggyError::UnsupportedOptionKey(key_preview(name.as_str()))
            }));
    }
    WireResetKeys::try_from(reset).map_err(|_| IggyError::InvalidCommand)
}

/// Build an options map from string key-values, all marked explicit.
///
/// Callers that also have typed fields insert those afterwards, so a typed
/// value wins on collision and keeps its canonical kind.
///
/// # Errors
///
/// `UnsupportedOptionKey` when a key is empty or over 255 bytes,
/// `InvalidOptionValue` when a value is. Both bounds come from the
/// header-field codec these entries ride.
fn raw_options_map(raw: &BTreeMap<String, String>) -> Result<ResourceOptions, IggyError> {
    let mut options = ResourceOptions::new();
    for (key, value) in raw {
        let entry = HeaderKey::from_str(key)
            .map_err(|_| IggyError::UnsupportedOptionKey(key_preview(key)))
            .and_then(|header_key| {
                HeaderValue::try_from(value.as_str())
                    .map(|header_value| (header_key, header_value))
                    .map_err(|_| IggyError::InvalidOptionValue(key_preview(key)))
            });
        match entry {
            Ok((header_key, header_value)) => {
                // Distinct strings make distinct keys, so nothing is replaced.
                let _: Option<OptionValue> =
                    options.insert(header_key, OptionValue::explicit(header_value));
            }
            Err(error) => {
                // A raw value may be a secret, the stream key among them.
                erase_options(options);
                return Err(error);
            }
        }
    }
    Ok(options)
}

/// An update's options in wire form: the keys to set and the keys to reset
/// to their defaults. Every other key keeps its stored value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OptionsPatch {
    /// The keys to set, with their new values.
    pub set: WireOptions,
    /// The keys to reset to their defaults.
    pub reset: WireResetKeys,
}

/// The options a `CreateStream` may carry.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct StreamCreateOptions {
    /// The stream's own data encryption key. `None` follows the server
    /// encryption setting. The server stores the key wrapped and never
    /// returns it, reads report only its source and fingerprint.
    pub encryption_key: Option<StreamEncryptionKey>,
    /// Keys sent as `String` values, for keys newer than this build. A typed
    /// field wins on collision.
    pub raw: BTreeMap<String, String>,
}

/// The options an update may change on a stream. Absent keys keep their
/// stored values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamUpdateOptions {
    /// `None` keeps the stream's name.
    pub name: Option<String>,
    /// Keys to reset to their defaults. No stream key is resettable yet, so a
    /// non-empty set is refused before anything is sent.
    pub reset: BTreeSet<OptionKey>,
    /// Keys to reset by name, for keys newer than this build. The server
    /// decides whether each one may be reset.
    pub raw_reset: BTreeSet<String>,
    /// Keys sent as `String` values, for updatable keys newer than this build.
    pub raw: BTreeMap<String, String>,
}

/// The options an update may change on a topic.
///
/// Absent keys keep their stored values. Create-only settings (compression,
/// `segment_size`, durability, flush thresholds, preallocation, resize policy)
/// have no field here, so a caller cannot send one only to learn at the server
/// that it was refused.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicUpdateOptions {
    /// `None` keeps the topic's name.
    pub name: Option<String>,
    /// `None` keeps the topic's current expiry. `ServerDefault` changes
    /// nothing, use `reset` to return to the default.
    pub message_expiry: Option<IggyExpiry>,
    /// `None` keeps the topic's current cap. `ServerDefault` changes nothing,
    /// use `reset` to return to the default.
    pub max_topic_size: Option<MaxTopicSize>,
    /// `Some(true)` turns tiered storage on. `None` keeps it as it is, and
    /// the server refuses `Some(false)`: an update never turns it off.
    pub tiered_storage: Option<bool>,
    /// `None` keeps the topic's current local retention age. `ServerDefault`
    /// changes nothing, use `reset` to return to the default.
    pub local_retention_age: Option<IggyExpiry>,
    /// `None` keeps the topic's current local retention size. `ServerDefault`
    /// changes nothing, use `reset` to return to the default.
    pub local_retention_size: Option<MaxTopicSize>,
    /// The durations to change on a geo topic. A `None` keeps the stored
    /// value. None of them can be reset.
    pub geo_durations: GeoTopicDurations,
    /// The mode to switch a geo topic to. `None` keeps its mode. The server
    /// switches only between [`GeoMode::Geo`] and [`GeoMode::GeoTiered`],
    /// see [`validate_geo_mode_switch`], and a mode cannot be reset.
    pub geo_mode: Option<GeoMode>,
    /// The read cache settings to change, on any topic. A `None` keeps the
    /// stored value. Neither can be reset.
    pub read_cache: TopicReadCache,
    /// Keys to reset to their defaults: `message_expiry`, `max_topic_size`,
    /// `local_retention_age` or `local_retention_size`.
    pub reset: BTreeSet<OptionKey>,
    /// Keys to reset by name, for keys newer than this build. The server
    /// decides whether each one may be reset.
    pub raw_reset: BTreeSet<String>,
    /// Keys sent as `String` values, for updatable keys newer than this build.
    pub raw: BTreeMap<String, String>,
}

/// The options a `CreateUser` may carry. No user key exists yet, the type
/// exists so the first one costs a field, not a signature change.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserCreateOptions {
    /// Keys sent as `String` values, for keys newer than this build.
    pub raw: BTreeMap<String, String>,
}

/// The options an update may change on a user. Absent keys keep their stored
/// values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserUpdateOptions {
    /// `None` keeps the username.
    pub username: Option<String>,
    /// `None` keeps the status. Deactivating a user ends its sessions.
    pub status: Option<UserStatus>,
    /// Keys to reset to their defaults. No user key is resettable yet, so a
    /// non-empty set is refused before anything is sent.
    pub reset: BTreeSet<OptionKey>,
    /// Keys to reset by name, for keys newer than this build. The server
    /// decides whether each one may be reset.
    pub raw_reset: BTreeSet<String>,
    /// Keys sent as `String` values, for updatable keys newer than this build.
    pub raw: BTreeMap<String, String>,
}

/// The durations of a geo topic that override the server settings of the same
/// name on each node.
///
/// Each is `None` when the topic sets none, and the node then applies its own
/// setting. They pace work that each node does for the topic, so they never
/// reach other datacenters, and a shadow topic has none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GeoTopicDurations {
    /// The longest time a send waits for the upload of its fresh object to
    /// start. One object carries the sends of every partition a shard leads,
    /// so a send also goes with an earlier upload.
    pub fresh_upload_interval: Option<IggyDuration>,
    /// The shortest time between two uploads of the positions that the
    /// offsets consumer groups store themselves wait for. Zero answers such a
    /// store at its local commit.
    pub consumer_offset_upload_interval: Option<IggyDuration>,
    /// How often a node uploads the changed positions of the topic's groups.
    pub positions_publish_interval: Option<IggyDuration>,
    /// How long the tombstone and the objects of the deleted topic stay in
    /// the object store.
    pub tombstone_grace: Option<IggyDuration>,
    /// How long, after a node starts, the group polls of the topic's
    /// partitions wait for the positions of the geo peers.
    pub positions_resume_timeout: Option<IggyDuration>,
    /// The longest wait between two long-term rewrites of a partition.
    pub long_term_rewrite_max_interval: Option<IggyDuration>,
}

impl GeoTopicDurations {
    /// The option key of each duration, in catalog order.
    pub const KEYS: [OptionKey; 6] = [
        OptionKey::FreshUploadInterval,
        OptionKey::ConsumerOffsetUploadInterval,
        OptionKey::PositionsPublishInterval,
        OptionKey::TombstoneGrace,
        OptionKey::PositionsResumeTimeout,
        OptionKey::LongTermRewriteMaxInterval,
    ];

    /// The duration that `key` names, `None` when it is unset or `key` is no
    /// duration of a geo topic.
    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only geo duration keys have a slot in this type"
    )]
    pub const fn get(&self, key: OptionKey) -> Option<IggyDuration> {
        match key {
            OptionKey::FreshUploadInterval => self.fresh_upload_interval,
            OptionKey::ConsumerOffsetUploadInterval => self.consumer_offset_upload_interval,
            OptionKey::PositionsPublishInterval => self.positions_publish_interval,
            OptionKey::TombstoneGrace => self.tombstone_grace,
            OptionKey::PositionsResumeTimeout => self.positions_resume_timeout,
            OptionKey::LongTermRewriteMaxInterval => self.long_term_rewrite_max_interval,
            _ => None,
        }
    }

    /// Set the duration that `key` names. Any other key changes nothing.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only geo duration keys have a slot in this type"
    )]
    pub const fn set(&mut self, key: OptionKey, duration: IggyDuration) {
        let slot = match key {
            OptionKey::FreshUploadInterval => &mut self.fresh_upload_interval,
            OptionKey::ConsumerOffsetUploadInterval => &mut self.consumer_offset_upload_interval,
            OptionKey::PositionsPublishInterval => &mut self.positions_publish_interval,
            OptionKey::TombstoneGrace => &mut self.tombstone_grace,
            OptionKey::PositionsResumeTimeout => &mut self.positions_resume_timeout,
            OptionKey::LongTermRewriteMaxInterval => &mut self.long_term_rewrite_max_interval,
            _ => return,
        };
        *slot = Some(duration);
    }

    /// The keys of the durations that are set, in catalog order.
    pub fn keys(&self) -> impl Iterator<Item = OptionKey> + '_ {
        Self::KEYS
            .into_iter()
            .filter(|key| self.get(*key).is_some())
    }

    /// Each duration that `self` sets, the others from `defaults`.
    #[must_use]
    pub const fn or(self, defaults: Self) -> Self {
        Self {
            fresh_upload_interval: match self.fresh_upload_interval {
                Some(duration) => Some(duration),
                None => defaults.fresh_upload_interval,
            },
            consumer_offset_upload_interval: match self.consumer_offset_upload_interval {
                Some(duration) => Some(duration),
                None => defaults.consumer_offset_upload_interval,
            },
            positions_publish_interval: match self.positions_publish_interval {
                Some(duration) => Some(duration),
                None => defaults.positions_publish_interval,
            },
            tombstone_grace: match self.tombstone_grace {
                Some(duration) => Some(duration),
                None => defaults.tombstone_grace,
            },
            positions_resume_timeout: match self.positions_resume_timeout {
                Some(duration) => Some(duration),
                None => defaults.positions_resume_timeout,
            },
            long_term_rewrite_max_interval: match self.long_term_rewrite_max_interval {
                Some(duration) => Some(duration),
                None => defaults.long_term_rewrite_max_interval,
            },
        }
    }

    fn insert_into(&self, options: &mut ResourceOptions) -> Result<(), IggyError> {
        for key in Self::KEYS {
            if let Some(duration) = self.get(key) {
                insert_explicit(options, key, duration.encode()?);
            }
        }
        Ok(())
    }
}

/// Topic overrides for object store reads and, in direct mode, local segment reads.
///
/// Each is `None` when the topic sets none, and the node then applies its own
/// setting. Zero is a value: it turns the setting off for the topic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopicReadCache {
    /// The bytes of what reads fetched that the nodes keep in memory for the
    /// topic, divided between its partitions. Each partition's share is a
    /// limit within the shared cache of its shard, not a reservation. Unset,
    /// only the cache of the shard bounds it.
    pub size: Option<IggyByteSize>,
    /// The most bytes that readahead fetches in front of a sequential reader
    /// of the topic.
    pub read_ahead: Option<IggyByteSize>,
}

impl TopicReadCache {
    /// The option key of each setting, in catalog order.
    pub const KEYS: [OptionKey; 2] = [OptionKey::ReadCacheSize, OptionKey::ReadAhead];

    /// The setting that `key` names, `None` when it is unset or `key` is no
    /// read cache setting.
    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only read cache keys have a slot in this type"
    )]
    pub const fn get(&self, key: OptionKey) -> Option<IggyByteSize> {
        match key {
            OptionKey::ReadCacheSize => self.size,
            OptionKey::ReadAhead => self.read_ahead,
            _ => None,
        }
    }

    /// Set the setting that `key` names. Any other key changes nothing.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only read cache keys have a slot in this type"
    )]
    pub const fn set(&mut self, key: OptionKey, bytes: IggyByteSize) {
        let slot = match key {
            OptionKey::ReadCacheSize => &mut self.size,
            OptionKey::ReadAhead => &mut self.read_ahead,
            _ => return,
        };
        *slot = Some(bytes);
    }

    /// Each setting that `self` sets, the others from `defaults`.
    #[must_use]
    pub const fn or(self, defaults: Self) -> Self {
        Self {
            size: match self.size {
                Some(bytes) => Some(bytes),
                None => defaults.size,
            },
            read_ahead: match self.read_ahead {
                Some(bytes) => Some(bytes),
                None => defaults.read_ahead,
            },
        }
    }

    fn insert_into(&self, options: &mut ResourceOptions) -> Result<(), IggyError> {
        for key in Self::KEYS {
            if let Some(bytes) = self.get(key) {
                insert_explicit(options, key, bytes.encode()?);
            }
        }
        Ok(())
    }
}

impl OptionKey {
    /// Whether the key is one of the [`GeoTopicDurations`], which only a geo
    /// topic has.
    #[must_use]
    pub fn is_geo_duration(self) -> bool {
        GeoTopicDurations::KEYS.contains(&self)
    }

    /// Whether an update can change the key on a geo topic in any mode: one of
    /// its [`GeoTopicDurations`] or of the [`TopicReadCache`] settings, its
    /// mode, which [`validate_geo_mode_switch`] rules on, or how long its
    /// local segments stay once the store holds them. A geo topic keeps its
    /// name and every other option but the one that
    /// [`Self::is_updatable_in_geo_mode`] adds.
    #[must_use]
    pub fn is_geo_updatable(self) -> bool {
        self.is_geo_duration()
            || TopicReadCache::KEYS.contains(&self)
            || matches!(
                self,
                Self::GeoMode | Self::LocalRetentionAge | Self::LocalRetentionSize
            )
    }

    /// Whether an update can change the key on a geo topic in `mode`: one that
    /// [`Self::is_geo_updatable`] names, or `tiered_storage` in a mode that
    /// [may tier](GeoMode::may_tier), which an update turns on and never off.
    #[must_use]
    pub fn is_updatable_in_geo_mode(self, mode: GeoMode) -> bool {
        self.is_geo_updatable() || (self == Self::TieredStorage && mode.may_tier())
    }
}

/// How a stream's messages are stored, read from its committed options.
#[derive(Debug, Clone, PartialEq)]
pub enum StreamEncryption {
    /// No wrap set: the stream is plaintext for life.
    Plaintext,
    /// Encrypted under the key the wrap set holds.
    Wrapped(WrapSet),
    /// Critical state this build cannot read. The stream is never served as
    /// plaintext then.
    Unavailable(IggyError),
}

/// A topic's effective settings, every one resolved: the stored value, or the
/// catalog default for a key the map does not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopicResolvedOptions {
    /// The algorithm that the topic reports. The server stores it and does
    /// not apply it to messages.
    pub compression_algorithm: CompressionAlgorithm,
    /// How long the topic keeps a message.
    pub message_expiry: IggyExpiry,
    /// The cap on the sealed segments of the whole topic.
    pub max_topic_size: MaxTopicSize,
    /// Which partition changes the topic allows. Always `GrowOnly` on a geo
    /// topic.
    pub partition_resize_policy: PartitionResizePolicy,
    /// Whether sealed segments move to the object store.
    pub tiered_storage: bool,
    /// Never above `message_expiry`: a tiered topic cannot keep a segment on
    /// disk longer than it keeps the segment at all.
    pub local_retention_age: IggyExpiry,
    /// Never above `max_topic_size`, as `local_retention_age` is bounded.
    pub local_retention_size: MaxTopicSize,
    /// Normal or geo, fixed at creation.
    pub topic_type: TopicType,
    /// `Some` exactly when `topic_type` is geo.
    pub geo_mode: Option<GeoMode>,
    /// All `None` unless `topic_type` is geo.
    pub geo_durations: GeoTopicDurations,
    /// On every topic type.
    pub read_cache: TopicReadCache,
    /// The partition-facing knobs, with the shard-default semantics of
    /// [`TopicRuntimeOptions`].
    pub runtime: TopicRuntimeOptions,
}

impl TopicResolvedOptions {
    fn message_expiry_of(parsed: &TopicCreateOptions) -> IggyExpiry {
        parsed
            .message_expiry
            .unwrap_or_else(|| IggyExpiry::from(DEFAULT_MESSAGE_EXPIRY))
    }

    fn max_topic_size_of(parsed: &TopicCreateOptions) -> MaxTopicSize {
        parsed
            .max_topic_size
            .unwrap_or_else(|| MaxTopicSize::from(DEFAULT_MAX_TOPIC_SIZE))
    }
}

impl StreamCreateOptions {
    /// Encode the present keys into a create options block.
    ///
    /// # Errors
    ///
    /// See `raw_options_map`.
    pub fn to_wire(&self) -> Result<WireOptions, IggyError> {
        let options = self.to_option_map()?;
        let wire =
            crate::wire_conversions::resource_options_to_wire(&options, OptionsProvenance::All);
        erase_options(options);
        wire
    }

    /// The present keys as string values for an HTTP body. The key travels as
    /// canonical standard base64.
    ///
    /// # Errors
    ///
    /// See `raw_options_map`.
    pub fn to_input_map(&self) -> Result<BTreeMap<String, OptionInputValue>, IggyError> {
        let options = self.to_option_map()?;
        let input = option_input_map(&options);
        erase_options(options);
        input
    }

    /// The present keys as a map that holds the key itself, so callers erase it.
    fn to_option_map(&self) -> Result<ResourceOptions, IggyError> {
        let mut options = raw_options_map(&self.raw)?;
        if let Some(key) = &self.encryption_key {
            match HeaderValue::try_from(key.as_bytes().as_slice()) {
                Ok(value) => insert_explicit(&mut options, OptionKey::EncryptionKey, value),
                Err(error) => {
                    erase_options(options);
                    return Err(error);
                }
            }
        }
        Ok(options)
    }
}

impl StreamUpdateOptions {
    /// Encode the patch for `UpdateResource`.
    ///
    /// # Errors
    ///
    /// `InvalidCommand` when the patch changes nothing or names a key both
    /// set and reset, the server's admission error for a key that cannot be
    /// reset, `InvalidStreamName` for a name that does not fit.
    pub fn to_patch(&self) -> Result<OptionsPatch, IggyError> {
        options_patch(
            OptionsScope::Stream,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    /// The patch as an HTTP update body: set keys with their values, reset keys
    /// in the `reset` array.
    ///
    /// # Errors
    ///
    /// See [`Self::to_patch`].
    pub fn to_update_body(&self) -> Result<OptionsUpdate, IggyError> {
        update_body(
            OptionsScope::Stream,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    fn to_option_map(&self) -> Result<ResourceOptions, IggyError> {
        let mut options = raw_options_map(&self.raw)?;
        if let Some(name) = &self.name {
            insert_text(&mut options, OptionKey::Name, name);
        }
        Ok(options)
    }
}

impl TopicUpdateOptions {
    /// Encode the patch for `UpdateResource`, in canonical kinds.
    ///
    /// # Errors
    ///
    /// `InvalidCommand` when the patch changes nothing or names a key both
    /// set and reset, `OptionNotUpdatable` for a create-only key,
    /// `OptionNotResettable` for a key without a default, `InvalidTopicName`
    /// for a name that does not fit.
    pub fn to_patch(&self) -> Result<OptionsPatch, IggyError> {
        options_patch(
            OptionsScope::Topic,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    /// The patch as an HTTP update body.
    ///
    /// # Errors
    ///
    /// See [`Self::to_patch`].
    pub fn to_update_body(&self) -> Result<OptionsUpdate, IggyError> {
        update_body(
            OptionsScope::Topic,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    fn to_option_map(&self) -> Result<ResourceOptions, IggyError> {
        let mut options = raw_options_map(&self.raw)?;
        if let Some(name) = &self.name {
            insert_text(&mut options, OptionKey::Name, name);
        }
        if let Some(message_expiry) = self.message_expiry
            && message_expiry != IggyExpiry::ServerDefault
        {
            insert_explicit(
                &mut options,
                OptionKey::MessageExpiry,
                message_expiry.encode()?,
            );
        }
        if let Some(max_topic_size) = self.max_topic_size
            && max_topic_size != MaxTopicSize::ServerDefault
        {
            insert_explicit(
                &mut options,
                OptionKey::MaxTopicSize,
                max_topic_size.encode()?,
            );
        }
        if let Some(tiered_storage) = self.tiered_storage {
            insert_explicit(
                &mut options,
                OptionKey::TieredStorage,
                tiered_storage.encode()?,
            );
        }
        if let Some(local_retention_age) = self.local_retention_age
            && local_retention_age != IggyExpiry::ServerDefault
        {
            insert_explicit(
                &mut options,
                OptionKey::LocalRetentionAge,
                local_retention_age.encode()?,
            );
        }
        if let Some(local_retention_size) = self.local_retention_size
            && local_retention_size != MaxTopicSize::ServerDefault
        {
            insert_explicit(
                &mut options,
                OptionKey::LocalRetentionSize,
                local_retention_size.encode()?,
            );
        }
        self.geo_durations.insert_into(&mut options)?;
        if let Some(geo_mode) = self.geo_mode {
            insert_explicit(&mut options, OptionKey::GeoMode, geo_mode.encode()?);
        }
        self.read_cache.insert_into(&mut options)?;
        Ok(options)
    }
}

impl UserCreateOptions {
    /// Encode the present keys into a create options block.
    ///
    /// # Errors
    ///
    /// See `raw_options_map`.
    pub fn to_wire(&self) -> Result<WireOptions, IggyError> {
        crate::wire_conversions::resource_options_to_wire(
            &raw_options_map(&self.raw)?,
            OptionsProvenance::All,
        )
    }

    /// The present keys as values for an HTTP body.
    ///
    /// # Errors
    ///
    /// See `raw_options_map`.
    pub fn to_input_map(&self) -> Result<BTreeMap<String, OptionInputValue>, IggyError> {
        option_input_map(&raw_options_map(&self.raw)?)
    }
}

impl UserUpdateOptions {
    /// Encode the patch for `UpdateResource`.
    ///
    /// # Errors
    ///
    /// `InvalidCommand` when the patch changes nothing or names a key both
    /// set and reset, the server's admission error for a key that cannot be
    /// reset, `InvalidUsername` for a username that does not fit.
    pub fn to_patch(&self) -> Result<OptionsPatch, IggyError> {
        options_patch(
            OptionsScope::User,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    /// The patch as an HTTP update body.
    ///
    /// # Errors
    ///
    /// See [`Self::to_patch`].
    pub fn to_update_body(&self) -> Result<OptionsUpdate, IggyError> {
        update_body(
            OptionsScope::User,
            &self.to_option_map()?,
            &self.reset,
            &self.raw_reset,
            !self.raw.is_empty(),
        )
    }

    fn to_option_map(&self) -> Result<ResourceOptions, IggyError> {
        let mut options = raw_options_map(&self.raw)?;
        if let Some(username) = &self.username {
            insert_text(&mut options, OptionKey::Username, username);
        }
        if let Some(status) = self.status {
            insert_explicit(&mut options, OptionKey::Status, status.encode()?);
        }
        Ok(options)
    }
}

impl From<&ResourceOptions> for StreamEncryption {
    fn from(options: &ResourceOptions) -> Self {
        match critical_wrap_set(options) {
            Ok(Some(set)) => Self::Wrapped(set),
            Ok(None) => Self::Plaintext,
            Err(error) => Self::Unavailable(error),
        }
    }
}

impl From<&ResourceOptions> for TopicResolvedOptions {
    /// Degrades per key: an entry this build cannot read resolves to its
    /// catalog default and leaves every other setting intact.
    fn from(options: &ResourceOptions) -> Self {
        let parsed = TopicCreateOptions::from_resource_options(options);
        let message_expiry = Self::message_expiry_of(&parsed);
        let max_topic_size = Self::max_topic_size_of(&parsed);
        // Admission refuses an explicit value above the topic's own
        // retention, but two updates can race past it, and a refusal at apply
        // would depend on the build that applies. So the smaller one wins
        // here, on every node alike.
        let local_retention_age = parsed
            .local_retention_age
            .unwrap_or_else(|| IggyExpiry::from(DEFAULT_LOCAL_RETENTION_AGE));
        let local_retention_size = parsed
            .local_retention_size
            .unwrap_or_else(|| MaxTopicSize::from(DEFAULT_LOCAL_RETENTION_SIZE));
        let topic_type = parsed.topic_type.unwrap_or_default();
        Self {
            compression_algorithm: parsed.compression_algorithm.unwrap_or_default(),
            message_expiry,
            max_topic_size,
            // Admission stores `grow_only` on every geo topic. Any other stored
            // policy is ignored rather than trusted, as a stored mode is on a
            // normal topic.
            partition_resize_policy: match topic_type {
                TopicType::Geo => PartitionResizePolicy::GrowOnly,
                TopicType::Normal => parsed.partition_resize_policy.unwrap_or_default(),
            },
            // Admission stores `true` on every `geo_link` topic. Any other
            // stored value is ignored rather than trusted, as a stored
            // resize policy is on a geo topic.
            tiered_storage: parsed.tiered_storage.unwrap_or(DEFAULT_TIERED_STORAGE),
            local_retention_age: if expiry_micros(local_retention_age)
                > expiry_micros(message_expiry)
            {
                message_expiry
            } else {
                local_retention_age
            },
            local_retention_size: if size_bytes(local_retention_size) > size_bytes(max_topic_size) {
                max_topic_size
            } else {
                local_retention_size
            },
            topic_type,
            // Admission refuses a mode on a normal topic, so a stored one is
            // ignored rather than trusted.
            geo_mode: match topic_type {
                TopicType::Geo => Some(parsed.geo_mode.unwrap_or_default()),
                TopicType::Normal => None,
            },
            // Admission refuses them on a normal topic, as a mode.
            geo_durations: match topic_type {
                TopicType::Geo => parsed.geo_durations,
                TopicType::Normal => GeoTopicDurations::default(),
            },
            read_cache: parsed.read_cache,
            runtime: TopicRuntimeOptions::from(&parsed),
        }
    }
}

impl Debug for StreamCreateOptions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let raw: BTreeMap<&str, &str> = self
            .raw
            .iter()
            .map(|(key, value)| {
                let shown = if key.as_str() == <&str>::from(OptionKey::EncryptionKey) {
                    "<redacted>"
                } else {
                    value.as_str()
                };
                (key.as_str(), shown)
            })
            .collect();
        formatter
            .debug_struct("StreamCreateOptions")
            .field("encryption_key", &self.encryption_key)
            .field("raw", &raw)
            .finish()
    }
}

/// Insert a text column value. Text that no header value holds travels as a
/// value of a kind the column never accepts, so admission reports the
/// column's own error after every check that comes before it.
fn insert_text(options: &mut ResourceOptions, key: OptionKey, text: &str) {
    let value = HeaderValue::try_from(text).unwrap_or_else(|_| HeaderValue::from(false));
    insert_explicit(options, key, value);
}

/// Insert a value that the client set. An options type inserts its typed
/// fields after its raw entries, so a typed value replaces a raw one.
fn insert_explicit(options: &mut ResourceOptions, key: OptionKey, value: HeaderValue) {
    let _: Option<OptionValue> = options.insert(HeaderKey::from(key), OptionValue::explicit(value));
}

/// Validate a patch for `scope` and encode its set and reset parts.
fn options_patch(
    scope: OptionsScope,
    set: &ResourceOptions,
    reset: &BTreeSet<OptionKey>,
    raw_reset: &BTreeSet<String>,
    has_raw_set: bool,
) -> Result<OptionsPatch, IggyError> {
    let reset = validate_patch(scope, set, reset, raw_reset, has_raw_set)?;
    Ok(OptionsPatch {
        set: crate::wire_conversions::resource_options_to_wire(set, OptionsProvenance::All)?,
        reset: wire_reset_names(reset.iter().map(String::as_str))?,
    })
}

fn update_body(
    scope: OptionsScope,
    set: &ResourceOptions,
    reset: &BTreeSet<OptionKey>,
    raw_reset: &BTreeSet<String>,
    has_raw_set: bool,
) -> Result<OptionsUpdate, IggyError> {
    let reset = validate_patch(scope, set, reset, raw_reset, has_raw_set)?;
    let set = option_input_map(set)?;
    if set.contains_key(RESET_FIELD) {
        return Err(IggyError::UnsupportedOptionKey(RESET_FIELD.to_owned()));
    }
    Ok(OptionsUpdate {
        set,
        reset: reset.into_iter().collect(),
    })
}

/// Check a patch the way server admission does and return its reset names.
///
/// A patch with raw entries gets only the structural checks, because the
/// server's catalog may know keys or flags this build does not. The server
/// decides the rest, so a refusal never reads differently on either side.
fn validate_patch(
    scope: OptionsScope,
    set: &ResourceOptions,
    reset: &BTreeSet<OptionKey>,
    raw_reset: &BTreeSet<String>,
    has_raw_set: bool,
) -> Result<Vec<String>, IggyError> {
    let names: Vec<String> = reset
        .iter()
        .map(ToString::to_string)
        .chain(raw_reset.iter().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if has_raw_set || !raw_reset.is_empty() {
        let overlaps = names
            .iter()
            .any(|name| set.keys().any(|key| key.as_bytes() == name.as_bytes()));
        if overlaps || (set.is_empty() && names.is_empty()) {
            return Err(IggyError::InvalidCommand);
        }
        return Ok(names);
    }
    let block = crate::wire_conversions::resource_options_to_wire(set, OptionsProvenance::All)?;
    // Only the verdict counts: the server admits the patch again.
    let _: AdmittedOptions = admit(
        scope,
        OptionOperation::Update,
        &block,
        &names,
        &OptionAdmissionContext::default(),
    )?;
    Ok(names)
}

fn option_input_map(
    options: &ResourceOptions,
) -> Result<BTreeMap<String, OptionInputValue>, IggyError> {
    options
        .iter()
        .map(|(key, option)| {
            Ok((
                String::from_utf8_lossy(key.as_bytes()).into_owned(),
                OptionInputValue::try_from(&option.value)?,
            ))
        })
        .collect()
}

/// A topic's resolved runtime knobs, as carried from the metadata plane to
/// each of its partitions.
///
/// An unset segment size uses `DEFAULT_SEGMENT_SIZE`; other unset fields keep
/// their shard defaults. Topics without an options block (simulator, unit
/// tests) have no resolved values to carry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one independent runtime knob"
)]
pub struct TopicRuntimeOptions {
    /// Size at which a segment is sealed. `None` is [`DEFAULT_SEGMENT_SIZE`].
    pub segment_size: Option<IggyByteSize>,
    /// When a send of a message completes.
    pub durability: Durability,
    /// When an explicit consumer offset store or delete completes.
    pub consumer_offset_durability: Durability,
    /// Flush the journal once it holds this many messages. `None` keeps the
    /// shard default.
    pub messages_required_to_save: Option<u32>,
    /// Flush the journal once it holds this many bytes. `None` keeps the
    /// shard default.
    pub size_of_messages_required_to_save: Option<IggyByteSize>,
    /// Whether a segment reserves its disk space when it opens. `None` keeps
    /// the shard default.
    pub preallocate_segments: Option<bool>,
    /// Age past a segment's first batch at which a batch starts the next
    /// segment. See [`Self::effective_segment_max_age`].
    pub segment_max_age: Option<IggyExpiry>,
    /// Whether each partition of the topic keeps a chain file, which lists
    /// the sealed segments that it tiers. A geo topic does only in the
    /// `geo_link` mode, and so does the shadow of one.
    pub tiered_storage: bool,
    /// Whether each partition of the topic places its batches: it replicates
    /// and keeps where the messages of a batch sit in the object store, not
    /// the messages. A geo topic in the `geo` mode does. A partition reads
    /// it for its next send only, so it may change on a live partition.
    pub places_batches: bool,
    /// Whether each partition of the topic keeps the long-term log: it
    /// rewrites its sealed segments into long-term segments in this
    /// cluster's own store and publishes the manifest that peers follow. A
    /// geo topic in the `geo` or the `geo_tiered` mode does, whichever shape
    /// its batches have.
    pub long_term_log: bool,
    /// Whether the topic is a geo topic of this cluster, in any mode. The
    /// metadata primary publishes its object in the cluster's own store,
    /// which is what a peer that reads the store adopts the topic from. See
    /// [`Self::awaits_topic_object`] for the produce gate.
    pub geo_topic: bool,
    /// Whether the topic is a geo topic of this cluster in the `geo_link`
    /// mode: each partition keeps a replicated local log that takes the
    /// sends of clients and acknowledges them without any upload. With
    /// `tiered_storage` it tiers its sealed segments into this cluster's own
    /// store. Peers pull its committed messages over the client protocol.
    pub geo_link_origin: bool,
    /// Whether the topic is the shadow of a peer's `geo_link` topic: each
    /// partition keeps its own replicated local log, which only the link
    /// appends to, at the origin's offsets, and which can tier into this
    /// cluster's own store. It follows no log in the peer's store. Only
    /// [`fix_options_by_mode`] sets it, from the shadow record of the topic,
    /// because the stored options of a shadow topic are those of a normal
    /// topic.
    pub geo_link_shadow: bool,
}

impl TopicRuntimeOptions {
    /// Whether the primary of each partition takes no produce before it
    /// reads the topic's object back from the store. A reader of the store
    /// must be able to describe the topic of every message it finds there,
    /// so a geo topic whose messages peers read from the store waits. Peers
    /// pull a `geo_link` topic over the link and learn of it there, so its
    /// sends never wait for the store.
    #[must_use]
    pub const fn awaits_topic_object(self) -> bool {
        self.geo_topic && !self.geo_link_origin
    }

    /// Whether each partition keeps the long-term log. A topic that places
    /// its batches does, whatever `long_term_log` says, since only the
    /// long-term log holds what its placed batches name once the fresh
    /// objects go.
    #[must_use]
    pub const fn keeps_long_term_log(self) -> bool {
        self.long_term_log || self.places_batches
    }

    /// The segment size, or [`DEFAULT_SEGMENT_SIZE`] when the topic sets none.
    #[must_use]
    pub fn effective_segment_size(self) -> IggyByteSize {
        self.segment_size
            .unwrap_or_else(|| IggyByteSize::from(DEFAULT_SEGMENT_SIZE))
    }

    /// Microseconds past a segment's first batch at which a batch starts the
    /// next segment, or `None` when segments roll by size alone.
    #[must_use]
    pub const fn effective_segment_max_age(self) -> Option<u64> {
        match self.segment_max_age {
            Some(IggyExpiry::ExpireDuration(age)) => Some(age.as_micros()),
            Some(IggyExpiry::ServerDefault | IggyExpiry::NeverExpire) | None => None,
        }
    }

    /// Derive the runtime knobs from a topic's persisted options map.
    ///
    /// Degrades per key, not per map. An entry this build cannot interpret
    /// leaves its own knob unset and every other knob intact, so one key a
    /// newer node wrote cannot silently drop a topic's durability or
    /// reset its segment size along with it.
    #[must_use]
    pub fn from_resource_options(options: &ResourceOptions) -> Self {
        Self::from(&TopicCreateOptions::from_resource_options(options))
    }
}

impl From<&TopicCreateOptions> for TopicRuntimeOptions {
    fn from(parsed: &TopicCreateOptions) -> Self {
        Self {
            segment_size: parsed.segment_size,
            durability: parsed.durability,
            consumer_offset_durability: parsed.consumer_offset_durability,
            messages_required_to_save: parsed.messages_required_to_save,
            size_of_messages_required_to_save: parsed.size_of_messages_required_to_save,
            preallocate_segments: parsed.preallocate_segments,
            segment_max_age: parsed.segment_max_age,
            tiered_storage: parsed.tiered_storage == Some(true),
            places_batches: parsed
                .resolved_geo_mode()
                .is_some_and(GeoMode::places_batches),
            long_term_log: matches!(
                parsed.resolved_geo_mode(),
                Some(GeoMode::Geo | GeoMode::GeoTiered)
            ),
            geo_topic: parsed.is_geo(),
            geo_link_origin: parsed.resolved_geo_mode().is_some_and(GeoMode::is_link),
            geo_link_shadow: false,
        }
    }
}

/// Typed view of the known topic option keys, parsed from a wire block.
///
/// Optional fields left as `None` resolve from server defaults at admission.
/// The two durability fields instead default independently to `Replicated`
/// and are sent explicitly. Provenance describes the wire request, not whether
/// application code assigned a field after constructing its default value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicCreateOptions {
    /// Partitions to allocate. NOT an option key: it fills the `CreateTopic`
    /// command's own fixed field, because it is an argument to the operation
    /// rather than a property of the topic (admission consumes it to compute
    /// assignments, and a stored count would go stale on the first
    /// `CreatePartitions`). Carried here so callers pass one bundle.
    /// `None` means [`DEFAULT_PARTITIONS_COUNT`].
    pub partitions_count: Option<u32>,
    /// Compression algorithm that the topic reports. The server stores it and
    /// does not apply it to messages. `None` resolves to the default.
    pub compression_algorithm: Option<CompressionAlgorithm>,
    /// How long the topic keeps a message. `None` resolves to never expire.
    pub message_expiry: Option<IggyExpiry>,
    /// Cap on the sealed segments of the whole topic, split across its
    /// partitions. `None` resolves to unlimited.
    pub max_topic_size: Option<MaxTopicSize>,
    /// Per-topic segment size. `None` resolves to 1 GiB at admission.
    /// `0` is normalized to `None`.
    pub segment_size: Option<IggyByteSize>,
    /// Message completion policy, independent of consumer-offset durability.
    /// A geo topic in the `geo` mode has no choice: the server ignores this
    /// and stores [`Durability::Persisted`].
    pub durability: Durability,
    /// Completion policy of explicit consumer offset stores and deletes. A
    /// geo topic in the `geo` mode has no choice here either.
    pub consumer_offset_durability: Durability,
    /// Immutable after creation. `None` resolves to
    /// [`PartitionResizePolicy::Mutable`], or to `GrowOnly` on a geo topic.
    pub partition_resize_policy: Option<PartitionResizePolicy>,
    /// Per-topic message-count flush threshold. `None` resolves to 1024.
    /// `0` is rejected.
    pub messages_required_to_save: Option<u32>,
    /// Per-topic byte flush threshold; `None` resolves against
    /// [`DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE`].
    pub size_of_messages_required_to_save: Option<IggyByteSize>,
    /// Whether this topic's segments reserve their bytes on open; `None`
    /// resolves against [`DEFAULT_PREALLOCATE_SEGMENTS`].
    pub preallocate_segments: Option<bool>,
    /// Nodes that store each partition; `None` resolves at admission to the
    /// server's `[cluster] default_replication_factor`, every node unless an
    /// operator set a number.
    pub replication_factor: Option<u32>,
    /// Age past a segment's first batch at which a batch starts the next
    /// segment. `None` resolves to never: segments roll by size alone.
    pub segment_max_age: Option<IggyExpiry>,
    /// Move sealed segments to the object store. `None` resolves to off.
    pub tiered_storage: Option<bool>,
    /// How long a tiered topic keeps an uploaded segment on local disk.
    /// `None` resolves to one day, or to a shorter `message_expiry`.
    pub local_retention_age: Option<IggyExpiry>,
    /// Topic-wide cap on the uploaded segments a tiered topic keeps on local
    /// disk. `None` resolves to unlimited, or to a finite `max_topic_size`.
    pub local_retention_size: Option<MaxTopicSize>,
    /// Fixed at creation. `None` resolves to [`TopicType::Normal`]. A geo
    /// topic needs an object store on every node of the cluster, except in
    /// the `geo_link` mode without `tiered_storage`. It refuses an encrypted
    /// stream, and `tiered_storage` in the other modes, and keeps its name,
    /// options and partition count.
    pub topic_type: Option<TopicType>,
    /// How a geo topic writes its messages. `None` resolves to
    /// [`GeoMode::Geo`] on a geo topic, and a normal topic refuses any mode.
    /// The server takes [`GeoMode::GeoLink`] only in a cluster that has an
    /// origin. An update can switch a topic between [`GeoMode::Geo`] and
    /// [`GeoMode::GeoTiered`], see [`validate_geo_mode_switch`].
    pub geo_mode: Option<GeoMode>,
    /// The durations of a geo topic that override the server settings of
    /// each node. A normal topic refuses them.
    pub geo_durations: GeoTopicDurations,
    /// The read cache settings that override the server settings of each
    /// node, on any topic.
    pub read_cache: TopicReadCache,
    /// String-valued keys with no typed field above, parsed server-side
    /// through each key's `FromStr`. Lets a client reach a key added to the
    /// server catalog after this build shipped. Outbound only: a typed field
    /// wins on collision in [`Self::to_wire`], and [`Self::parse`] never
    /// populates it.
    pub raw: BTreeMap<String, String>,
}

impl TopicCreateOptions {
    /// Whether these options make the topic geo.
    #[must_use]
    pub const fn is_geo(&self) -> bool {
        matches!(self.topic_type, Some(TopicType::Geo))
    }

    /// The mode these options give the topic: the one they name, or `geo`,
    /// on a geo topic. `None` on a normal topic, whatever mode it names.
    #[must_use]
    pub fn resolved_geo_mode(&self) -> Option<GeoMode> {
        self.is_geo().then(|| self.geo_mode.unwrap_or_default())
    }

    /// The durability a geo topic runs for its messages and its consumer
    /// offsets, or `None` on a normal topic, whose own options decide. See
    /// [`GeoMode::DURABILITY`].
    #[must_use]
    pub const fn fixed_durability(&self) -> Option<Durability> {
        if self.is_geo() {
            Some(GeoMode::DURABILITY)
        } else {
            None
        }
    }

    /// Whether the topic's mode makes it tier its sealed segments whatever
    /// `tiered_storage` these options name. No mode does.
    #[deprecated(
        since = "0.12.1-edge.9",
        note = "no mode fixes tiered_storage, use GeoMode::may_tier"
    )]
    #[must_use]
    pub const fn fixes_tiered_storage(&self) -> bool {
        false
    }

    /// Encode the present keys as [`Self::to_wire`] does, but leave out each
    /// durability key for which `is_supplied` returns false, as a client that
    /// omits that key sends the block.
    ///
    /// # Errors
    ///
    /// See [`Self::to_option_map`].
    pub fn to_explicit_wire(
        &self,
        is_supplied: impl Fn(&str) -> bool,
    ) -> Result<WireOptions, IggyError> {
        let mut options = self.to_option_map()?;
        for key in Durability::KEYS {
            if !is_supplied(<&str>::from(key)) {
                let _: Option<OptionValue> = options.remove(&HeaderKey::from(key));
            }
        }
        crate::wire_conversions::resource_options_to_wire(&options, OptionsProvenance::All)
    }

    /// Parse a wire options block against the topic catalog.
    ///
    /// # Errors
    ///
    /// `UnsupportedOptionKey` for a key outside the topic catalog,
    /// `InvalidOptionValue` when a value has the wrong kind or fails its
    /// type's `FromStr`.
    pub fn parse(options: &WireOptions) -> Result<Self, IggyError> {
        let mut parsed = Self::default();
        for entry in options {
            // Wire validation already enforced UTF-8 string keys.
            let key = String::from_utf8_lossy(entry.key);
            parsed.absorb_strict(&entry, &key)?;
        }
        Ok(parsed)
    }

    /// Parse a block that is already COMMITTED, skipping what this build
    /// cannot interpret.
    ///
    /// Admission gated the block against the catalog on the primary, once.
    /// Re-running that gate at apply would make the verdict depend on the
    /// build running it, so a replica that predates a key would reject an
    /// operation its peers accepted and diverge from the group permanently.
    /// The catalog belongs at the edge; apply only reads what it knows.
    #[must_use]
    pub fn parse_committed(options: &WireOptions) -> Self {
        let mut parsed = Self::default();
        for entry in options {
            let key = String::from_utf8_lossy(entry.key);
            // Discarding the error is the skip: see `absorb_strict`.
            let _: Option<()> = parsed.absorb_strict(&entry, &key).ok();
        }
        parsed
    }

    /// Fold one catalog entry into `self`, refusing an entry this build cannot
    /// interpret: a key outside the topic catalog, or a catalog key whose
    /// value kind or payload does not parse. Shared by [`Self::parse`] (wire
    /// block) and [`Self::from_resource_options`] (persisted map) so both read
    /// the identical key set, kinds and value bounds.
    ///
    /// Every arm assigns only after its own parse succeeds, which is what makes
    /// discarding the error a safe skip: a refused entry leaves `self` exactly
    /// as it found it.
    fn absorb_strict(
        &mut self,
        entry: &WireUserHeaderEntry<'_>,
        key: &str,
    ) -> Result<(), IggyError> {
        let option = key
            .parse::<OptionKey>()
            .ok()
            .filter(|option| {
                let descriptor = option.descriptor();
                descriptor.applies_to(OptionsScope::Topic)
                    && descriptor.storage == OptionStorage::Map
            })
            .ok_or_else(|| IggyError::UnsupportedOptionKey(key_preview(key)))?;
        match option {
            OptionKey::CompressionAlgorithm => {
                self.compression_algorithm = Some(CompressionAlgorithm::decode(option, entry)?);
            }
            OptionKey::MessageExpiry => {
                let expiry = IggyExpiry::decode(option, entry)?;
                self.message_expiry = (expiry != IggyExpiry::ServerDefault).then_some(expiry);
            }
            OptionKey::MaxTopicSize => {
                let size = MaxTopicSize::decode(option, entry)?;
                self.max_topic_size = (size != MaxTopicSize::ServerDefault).then_some(size);
            }
            OptionKey::SegmentSize => {
                let size = IggyByteSize::decode(option, entry)?;
                self.segment_size = (size.as_bytes_u64() != 0).then_some(size);
            }
            OptionKey::Durability => self.durability = Durability::decode(option, entry)?,
            OptionKey::ConsumerOffsetDurability => {
                self.consumer_offset_durability = Durability::decode(option, entry)?;
            }
            OptionKey::PartitionResizePolicy => {
                self.partition_resize_policy = Some(PartitionResizePolicy::decode(option, entry)?);
            }
            OptionKey::MessagesRequiredToSave => {
                self.messages_required_to_save = Some(u32::decode(option, entry)?);
            }
            OptionKey::SizeOfMessagesRequiredToSave => {
                let size = IggyByteSize::decode(option, entry)?;
                self.size_of_messages_required_to_save = (size.as_bytes_u64() != 0).then_some(size);
            }
            OptionKey::PreallocateSegments => {
                self.preallocate_segments = Some(bool::decode(option, entry)?);
            }
            OptionKey::ReplicationFactor => {
                self.replication_factor = Some(u32::decode(option, entry)?);
            }
            OptionKey::SegmentMaxAge => {
                let age = IggyExpiry::decode(option, entry)?;
                self.segment_max_age = (age != IggyExpiry::ServerDefault).then_some(age);
            }
            OptionKey::TieredStorage => {
                self.tiered_storage = Some(bool::decode(option, entry)?);
            }
            OptionKey::LocalRetentionAge => {
                let age = IggyExpiry::decode(option, entry)?;
                self.local_retention_age = (age != IggyExpiry::ServerDefault).then_some(age);
            }
            OptionKey::LocalRetentionSize => {
                let size = MaxTopicSize::decode(option, entry)?;
                self.local_retention_size = (size != MaxTopicSize::ServerDefault).then_some(size);
            }
            OptionKey::TopicType => self.topic_type = Some(TopicType::decode(option, entry)?),
            OptionKey::GeoMode => self.geo_mode = Some(GeoMode::decode(option, entry)?),
            OptionKey::FreshUploadInterval
            | OptionKey::ConsumerOffsetUploadInterval
            | OptionKey::PositionsPublishInterval
            | OptionKey::TombstoneGrace
            | OptionKey::PositionsResumeTimeout
            | OptionKey::LongTermRewriteMaxInterval => {
                self.geo_durations
                    .set(option, IggyDuration::decode(option, entry)?);
            }
            OptionKey::ReadCacheSize | OptionKey::ReadAhead => {
                self.read_cache
                    .set(option, IggyByteSize::decode(option, entry)?);
            }
            OptionKey::Name
            | OptionKey::Username
            | OptionKey::Status
            | OptionKey::EncryptionKey
            | OptionKey::EncryptionKeyWrapped
            | OptionKey::EncryptionKeySource
            | OptionKey::EncryptionKeyFingerprint
            | OptionKey::EncryptionKekFingerprint
            | OptionKey::ShadowOrigin
            | OptionKey::CriticalKeys => {
                return Err(IggyError::UnsupportedOptionKey(key_preview(key)));
            }
        }
        Ok(())
    }

    /// Field-wise overlay: every key this block sets wins, the rest fall back
    /// to `defaults`.
    ///
    /// Apply resolves the client block over the derived one this way. `raw` is
    /// dropped: by the time a block reaches apply, every key it named has
    /// already been parsed into a typed field or refused by admission.
    #[must_use]
    pub fn resolved_over(&self, defaults: &Self) -> Self {
        Self {
            partitions_count: self.partitions_count.or(defaults.partitions_count),
            compression_algorithm: self
                .compression_algorithm
                .or(defaults.compression_algorithm),
            message_expiry: self.message_expiry.or(defaults.message_expiry),
            max_topic_size: self.max_topic_size.or(defaults.max_topic_size),
            segment_size: self.segment_size.or(defaults.segment_size),
            durability: self.durability,
            consumer_offset_durability: self.consumer_offset_durability,
            partition_resize_policy: self
                .partition_resize_policy
                .or(defaults.partition_resize_policy),
            messages_required_to_save: self
                .messages_required_to_save
                .or(defaults.messages_required_to_save),
            size_of_messages_required_to_save: self
                .size_of_messages_required_to_save
                .or(defaults.size_of_messages_required_to_save),
            preallocate_segments: self.preallocate_segments.or(defaults.preallocate_segments),
            replication_factor: self.replication_factor.or(defaults.replication_factor),
            segment_max_age: self.segment_max_age.or(defaults.segment_max_age),
            tiered_storage: self.tiered_storage.or(defaults.tiered_storage),
            local_retention_age: self.local_retention_age.or(defaults.local_retention_age),
            local_retention_size: self.local_retention_size.or(defaults.local_retention_size),
            topic_type: self.topic_type.or(defaults.topic_type),
            geo_mode: self.geo_mode.or(defaults.geo_mode),
            geo_durations: self.geo_durations.or(defaults.geo_durations),
            read_cache: self.read_cache.or(defaults.read_cache),
            raw: BTreeMap::new(),
        }
    }

    /// Encode the present keys into a client options block, in canonical
    /// kinds. The client-side counterpart of [`Self::parse`].
    ///
    /// # Errors
    ///
    /// See [`Self::to_option_map`].
    pub fn to_wire(&self) -> Result<WireOptions, IggyError> {
        crate::wire_conversions::resource_options_to_wire(
            &self.to_option_map()?,
            OptionsProvenance::All,
        )
    }

    /// The present keys as a canonically-kinded option map.
    ///
    /// A typed field is inserted after the raw entries, so it wins on
    /// collision and keeps its canonical kind.
    ///
    /// # Errors
    ///
    /// See `raw_options_map`.
    pub fn to_option_map(&self) -> Result<ResourceOptions, IggyError> {
        let mut options = raw_options_map(&self.raw)?;
        if let Some(policy) = self.partition_resize_policy {
            insert_explicit(
                &mut options,
                OptionKey::PartitionResizePolicy,
                policy.encode()?,
            );
        }
        if let Some(algorithm) = self.compression_algorithm {
            let value = algorithm.encode()?;
            insert_explicit(&mut options, OptionKey::CompressionAlgorithm, value);
        }
        if let Some(expiry) = self.message_expiry {
            insert_explicit(&mut options, OptionKey::MessageExpiry, expiry.encode()?);
        }
        if let Some(size) = self.max_topic_size {
            insert_explicit(&mut options, OptionKey::MaxTopicSize, size.encode()?);
        }
        if let Some(size) = self.segment_size {
            insert_explicit(&mut options, OptionKey::SegmentSize, size.encode()?);
        }
        for (key, policy) in Durability::KEYS
            .into_iter()
            .zip([self.durability, self.consumer_offset_durability])
        {
            let name = <&str>::from(key);
            let policy = self.raw.get(name).map_or(Ok(policy), |raw| {
                let raw = raw
                    .parse::<Durability>()
                    .map_err(|_| IggyError::InvalidOptionValue(name.to_owned()))?;
                if policy.is_persisted() && raw != policy {
                    return Err(IggyError::InvalidOptionValue(name.to_owned()));
                }
                Ok(raw)
            })?;
            insert_explicit(&mut options, key, policy.encode()?);
        }
        if let Some(messages) = self.messages_required_to_save {
            let value = messages.encode()?;
            insert_explicit(&mut options, OptionKey::MessagesRequiredToSave, value);
        }
        if let Some(size) = self.size_of_messages_required_to_save {
            let value = size.encode()?;
            insert_explicit(&mut options, OptionKey::SizeOfMessagesRequiredToSave, value);
        }
        if let Some(preallocate) = self.preallocate_segments {
            let value = preallocate.encode()?;
            insert_explicit(&mut options, OptionKey::PreallocateSegments, value);
        }
        if let Some(factor) = self.replication_factor {
            insert_explicit(&mut options, OptionKey::ReplicationFactor, factor.encode()?);
        }
        if let Some(age) = self.segment_max_age {
            insert_explicit(&mut options, OptionKey::SegmentMaxAge, age.encode()?);
        }
        if let Some(tiered) = self.tiered_storage {
            insert_explicit(&mut options, OptionKey::TieredStorage, tiered.encode()?);
        }
        if let Some(age) = self.local_retention_age {
            insert_explicit(&mut options, OptionKey::LocalRetentionAge, age.encode()?);
        }
        if let Some(size) = self.local_retention_size {
            insert_explicit(&mut options, OptionKey::LocalRetentionSize, size.encode()?);
        }
        if let Some(topic_type) = self.topic_type {
            insert_explicit(&mut options, OptionKey::TopicType, topic_type.encode()?);
        }
        if let Some(geo_mode) = self.geo_mode {
            insert_explicit(&mut options, OptionKey::GeoMode, geo_mode.encode()?);
        }
        self.geo_durations.insert_into(&mut options)?;
        self.read_cache.insert_into(&mut options)?;
        Ok(options)
    }

    /// The present keys as HTTP body values, the same set and canonical
    /// values [`Self::to_wire`] encodes.
    ///
    /// # Errors
    ///
    /// See [`Self::to_option_map`].
    pub fn to_input_map(&self) -> Result<BTreeMap<String, OptionInputValue>, IggyError> {
        option_input_map(&self.to_option_map()?)
    }

    /// Parse a topic's PERSISTED options map (explicit plus admission-derived
    /// entries) back into typed values.
    ///
    /// The persisted map is the single source of truth for a topic's knobs:
    /// nothing on the STM `Topic` duplicates it per key, so a new key costs
    /// one catalog entry rather than one field on every stored type.
    ///
    /// Infallible by design. A persisted map can hold keys a newer build
    /// wrote, and refusing the whole map for one of them is what would make
    /// this replica read a topic differently from the node that stored it.
    /// Unreadable entries are skipped; their knobs stay unset and resolve
    /// against shard-wide config exactly as an absent key does.
    #[must_use]
    pub fn from_resource_options(options: &ResourceOptions) -> Self {
        let mut parsed = Self::default();
        for (key, option) in options {
            let key = String::from_utf8_lossy(key.as_bytes());
            let entry = WireUserHeaderEntry {
                key_kind: iggy_binary_protocol::WireHeaderKind(HeaderKind::String.as_code()),
                key: key.as_bytes(),
                value_kind: iggy_binary_protocol::WireHeaderKind(option.value.kind().as_code()),
                value: option.value.as_bytes(),
            };
            // Discarding the error is the skip: see `absorb_strict`.
            let _: Option<()> = parsed.absorb_strict(&entry, &key).ok();
        }
        parsed
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests;
