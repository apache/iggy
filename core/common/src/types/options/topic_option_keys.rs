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

//! Topic option catalog: the keys `CreateTopic` accepts.

/// Compression algorithm name (`none`, `gzip`).
pub const COMPRESSION_ALGORITHM: &str = "compression_algorithm";
/// Message expiry: `Uint64` micros or a humantime string (`7 days`).
pub const MESSAGE_EXPIRY: &str = "message_expiry";
/// Topic size cap: `Uint64` bytes or a byte-size string (`1 GiB`).
pub const MAX_TOPIC_SIZE: &str = "max_topic_size";
/// Segment size: `Uint64` bytes or a byte-size string (`128 MiB`).
/// Bounded: a 512-byte multiple within
/// [`super::MIN_TOPIC_SEGMENT_SIZE`]..=the server's segment ceiling.
pub const SEGMENT_SIZE: &str = "segment_size";
/// Message completion policy: `String`, either `replicated` or `persisted`.
pub const DURABILITY: &str = "durability";
/// Completion policy of explicit consumer offset stores and deletes:
/// `String`, either `replicated` or `persisted`.
pub const CONSUMER_OFFSET_DURABILITY: &str = "consumer_offset_durability";
/// Immutable partition-set policy: `String`, either `mutable` or `fixed`.
pub const PARTITION_RESIZE_POLICY: &str = "partition_resize_policy";
/// Flush the journal once it holds this many messages: `Uint32`.
/// Must be non-zero.
pub const MESSAGES_REQUIRED_TO_SAVE: &str = "messages_required_to_save";
/// Flush the journal once it holds this many bytes: `Uint64` or a
/// byte-size string. Paired with [`MESSAGES_REQUIRED_TO_SAVE`];
/// whichever threshold trips first flushes.
pub const SIZE_OF_MESSAGES_REQUIRED_TO_SAVE: &str = "size_of_messages_required_to_save";
/// Reserve the segment's bytes up front on a filesystem that supports it:
/// `Bool`, or the strings `true` / `false`.
///
/// Pairs with [`SEGMENT_SIZE`] -- preallocation reserves exactly that much,
/// so the two only make sense decided together.
pub const PREALLOCATE_SEGMENTS: &str = "preallocate_segments";
/// Nodes that store each partition: `Uint32`, create-only. Bounded by
/// [`super::MAX_REPLICATION_FACTOR`] and the cluster's node count.
pub const REPLICATION_FACTOR: &str = "replication_factor";
/// Age roll: `Uint64` micros or a humantime string (`1h`), create-only.
/// At least [`super::MIN_SEGMENT_MAX_AGE`], or `never_expire`; refused together
/// with [`PREALLOCATE_SEGMENTS`].
pub const SEGMENT_MAX_AGE: &str = "segment_max_age";
/// Move sealed segments to the object store. An update only turns it on.
pub const TIERED_STORAGE: &str = "tiered_storage";
/// How long a tiered topic keeps an uploaded segment on local disk, and a
/// geo topic in `geo` or `geo_tiered` a segment of either shape that its
/// long-term segments hold. At most a finite `message_expiry`.
pub const LOCAL_RETENTION_AGE: &str = "local_retention_age";
/// Topic-wide cap on the uploaded segments a tiered topic keeps on local
/// disk.
///
/// It also caps the segments that a geo topic in `geo` or `geo_tiered` keeps
/// there once its long-term segments hold them. At most a finite
/// `max_topic_size`.
pub const LOCAL_RETENTION_SIZE: &str = "local_retention_size";
/// `normal` or `geo`, as a `String`, create-only. See
/// [`super::TopicType`].
pub const TOPIC_TYPE: &str = "topic_type";
/// `geo`, `geo_tiered` or `geo_link`, as a `String`, only on a geo topic.
/// An update can switch between `geo` and `geo_tiered`. See
/// [`super::GeoMode`].
pub const GEO_MODE: &str = "geo_mode";
/// The longest time a send to a geo topic waits for its upload to start:
/// `Uint64` micros or a humantime string.
///
/// At most [`super::FRESH_UPLOAD_INTERVAL_MAX`]. Overrides `[tiered_storage]
/// fresh_upload_interval`. This and the five durations below are only
/// on a geo topic, where an update can change them but not reset them.
pub const FRESH_UPLOAD_INTERVAL: &str = "fresh_upload_interval";
/// The shortest time between two uploads of the positions that a geo
/// topic's own offset stores wait for, at most
/// [`super::CONSUMER_OFFSET_UPLOAD_INTERVAL_MAX`], zero for none.
pub const CONSUMER_OFFSET_UPLOAD_INTERVAL: &str = "consumer_offset_upload_interval";
/// How often a node uploads a geo topic's changed positions. Not zero.
pub const POSITIONS_PUBLISH_INTERVAL: &str = "positions_publish_interval";
/// How long a deleted geo topic's tombstone and objects stay. Not zero.
pub const TOMBSTONE_GRACE: &str = "tombstone_grace";
/// How long a geo topic's group polls wait for the peers' positions after
/// a node starts.
pub const POSITIONS_RESUME_TIMEOUT: &str = "positions_resume_timeout";
/// The longest wait between two long-term rewrites of a geo topic's
/// partition, at least [`super::LONG_TERM_REWRITE_MAX_INTERVAL_MIN`].
pub const LONG_TERM_REWRITE_MAX_INTERVAL: &str = "long_term_rewrite_max_interval";
/// Cache budget per node for object store reads and, in direct mode, local
/// segment reads, divided evenly across the topic's partitions.
///
/// `Uint64` or a byte-size string, zero for none, otherwise at least
/// [`super::TOPIC_READ_CACHE_SIZE_MIN`]. Overrides `[tiered_storage]
/// read_cache_size`. On every topic type, where an update can change it
/// but not reset it.
pub const READ_CACHE_SIZE: &str = "read_cache_size";
/// The most bytes that readahead fetches in front of a sequential reader
/// of the topic.
///
/// Zero for none, otherwise at least [`super::TOPIC_READ_AHEAD_MIN`].
/// Overrides `[tiered_storage] read_ahead`, and changes as
/// [`READ_CACHE_SIZE`] does.
pub const READ_AHEAD: &str = "read_ahead";
