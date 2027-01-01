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

use crate::error::ObjectStoreError;
use crate::fresh::FreshObjectId;
use crate::positions::{GeoLog, PositionsKey};
use crate::store::{MAX_KEY_LEN, MAX_KEY_SEGMENTS, validate_key};

const META: &str = "meta";
const MANIFEST: &str = "manifest.bin";
const MANIFEST_VERSION: &str = "manifest-";
const MANIFEST_VERSION_EXTENSION: &str = "bin";
const REMOVAL_MARKER: &str = "removing";
const IDENTITY: &str = "identity";
const FRESH: &str = "fresh";
const UPLOADS: &str = "uploads";
/// Hex digits of the id of an upload in parts in the key of its parts.
const UPLOAD_ID_DIGITS: usize = 32;
/// Decimal digits of a part number in the key of the part.
const PART_NUMBER_DIGITS: usize = 5;
/// Hexadecimal digits of a fresh object's id.
const FRESH_ID_DIGITS: usize = 32;
/// Hexadecimal digits of the replica in a fresh object's key.
const FRESH_REPLICA_DIGITS: usize = 2;
/// Hexadecimal digits of the shard in a fresh object's key.
const FRESH_SHARD_DIGITS: usize = 4;
const TOPICS: &str = "topics";
const POSITIONS: &str = "positions";
const PULLERS: &str = "pullers";
const RECOVERY: &str = "recovery";
const RECOVERED: &str = "recovered";
const RECOVERY_RECORD: &str = "record";
const RECOVERY_REPORT: &str = "report.json";
const PEERS: &str = "peers";
const PROBES: &str = "probes";
/// Decimal digits of `u64::MAX`: the most that an id takes, and the width of
/// a zero-padded offset.
const U64_DIGITS: usize = 20;
/// The longest part of a key after the root: the `.index` key of a long-term
/// segment whose four ids and two offsets are all `u64::MAX`.
const LONGEST_SUFFIX_LEN: usize = 6 * (1 + U64_DIGITS) + 1 + SegmentObject::Index.extension().len();
/// The longest root that leaves room for every key under it.
const MAX_ROOT_LEN: usize = MAX_KEY_LEN - LONGEST_SUFFIX_LEN;
/// The most segments that a key adds after the root: `meta`, four ids and
/// `manifest.bin`.
const MOST_SUFFIX_SEGMENTS: usize = 6;
/// The most segments of a root that leaves room for every key under it.
const MAX_ROOT_SEGMENTS: usize = MAX_KEY_SEGMENTS - MOST_SUFFIX_SEGMENTS;

/// Where the objects of one partition incarnation live.
///
/// A partition records its prefix once, in its chain file, and builds every
/// key from that record. It never builds a key from its local ids at read
/// time, because a follower or a restored partition reads objects that other
/// ids wrote. Stream, topic and partition ids are reused after a delete, so
/// `created_revision`, which is unique across the cluster, tells the
/// incarnations apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectPrefix {
    /// The id of the partition's stream, as the prefix was recorded.
    pub stream_id: u64,
    /// The id of the partition's topic, as the prefix was recorded.
    pub topic_id: u64,
    /// The id of the partition in its topic.
    pub partition_id: u64,
    /// The metadata revision that created the partition, unique across the
    /// cluster.
    pub created_revision: u64,
}

/// One of the two objects of a tiered segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SegmentObject {
    /// The segment's `.log`, byte for byte.
    Log,
    /// The uploader's sparse `.index`.
    Index,
}

impl SegmentObject {
    /// Both objects of a segment, the `.log` first.
    pub const ALL: [Self; 2] = [Self::Log, Self::Index];

    /// The extension of the object's key, without the dot: `log` or `index`.
    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::Index => "index",
        }
    }
}

/// The parts of a segment object's key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SegmentKey {
    /// The partition incarnation of the segment.
    pub prefix: ObjectPrefix,
    /// The offset of the segment's first message.
    pub start_offset: u64,
    /// Which of the segment's two objects the key names.
    pub object: SegmentObject,
}

/// The parts of a geo topic object's key: the topic incarnation it describes.
///
/// Every partition of a geo topic comes with the topic, so they all share
/// its `created_revision`, and their [`ObjectPrefix`]es follow from this key
/// and the partition count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicKey {
    /// The origin's id of the topic's stream.
    pub stream_id: u64,
    /// The origin's id of the topic.
    pub topic_id: u64,
    /// The metadata revision at which the origin created the topic and its
    /// partitions.
    pub created_revision: u64,
}

impl TopicKey {
    /// Where the objects of the topic's partition `partition_id` live.
    #[must_use]
    pub const fn partition_prefix(&self, partition_id: u64) -> ObjectPrefix {
        ObjectPrefix {
            stream_id: self.stream_id,
            topic_id: self.topic_id,
            partition_id,
            created_revision: self.created_revision,
        }
    }
}

/// The parts of the key of one object of a long-term segment: a segment of a
/// partition that places its batches.
///
/// The key names where the segment ends as well as where it starts. Two
/// segments from one offset that end at different offsets are then two
/// objects, and a segment that takes the place of several never has the key
/// of one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LongTermKey {
    /// The partition incarnation of the segment.
    pub prefix: ObjectPrefix,
    /// The offset of the segment's first message.
    pub start_offset: u64,
    /// The offset of the segment's last message.
    pub end_offset: u64,
    /// Which of the segment's two objects the key names.
    pub object: SegmentObject,
}

/// Builds and parses the keys of tiered storage under the bucket prefix from
/// configuration, its root:
///
/// ```text
/// {root}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.log
/// {root}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}.index
/// {root}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}-{end_offset:020}.log
/// {root}/{stream_id}/{topic_id}/{partition_id}/{created_revision}/{start_offset:020}-{end_offset:020}.index
/// {root}/meta/{stream_id}/{topic_id}/{partition_id}/{created_revision}/manifest.bin
/// {root}/meta/identity
/// {root}/meta/probes/{replica:02x}
/// {root}/meta/fresh/{replica:02x}/{object_id:032x}
/// {root}/meta/topics/{stream_id}/{topic_id}/{created_revision}
/// ```
///
/// The zero-padded offset matches the segment's file name on disk, so a
/// listing returns the segments of an incarnation in offset order. The keys
/// with two offsets are those of long-term segments, and neither parser
/// accepts a key of the other kind. Ids are decimal and never `meta`, so no
/// segment key falls under `{root}/meta/`.
/// Under `{root}/meta/`, a manifest key goes on with an id, and `identity`,
/// `probes`, `fresh` and `topics` are not ids, so no two kinds share a key. The
/// cluster's identity is not part of any key: the store identity object
/// under [`Self::identity_key`] claims the root for one cluster.
///
/// One listing of [`Self::topics_prefix`] finds the object of every geo
/// topic under the root, and one listing of [`Self::stream_topics_prefix`]
/// finds those of one stream.
///
/// Roots never nest in the keys of another root, so two clusters can share a
/// bucket under roots such as `iggy` and `iggy/b`. A listing under a root
/// still returns the keys of every longer root, so retire and the orphan
/// sweep delete only the keys that [`Self::parse_segment_key`] or
/// [`Self::parse_long_term_key`] accepts and the keys that
/// [`Self::manifest_key`] builds, and the sweep of geo topic objects acts
/// only on the keys that [`Self::parse_topic_key`] accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyLayout {
    root: String,
}

impl KeyLayout {
    /// The layout under `root`.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] when `root` is not a valid key, for
    /// example when it is empty or ends with `/`. The same error comes for a
    /// root longer than 892 bytes or with more than 248 segments, because
    /// the longest key under it would then break [`MAX_KEY_LEN`] or
    /// [`MAX_KEY_SEGMENTS`]. It also comes for a root with a segment after
    /// its first that is all digits or `meta`. The keys under the shorter
    /// root continue with such a segment, so the two roots would share keys.
    pub fn new(root: impl Into<String>) -> Result<Self, ObjectStoreError> {
        // The docs and the reasons below spell out these limits.
        const _: () = assert!(MAX_ROOT_LEN == 892 && MAX_ROOT_SEGMENTS == 248);
        let root = root.into();
        validate_key(&root)?;
        let reason = if root.len() > MAX_ROOT_LEN {
            "is longer than 892 bytes, the most that a root can take"
        } else if root.split('/').count() > MAX_ROOT_SEGMENTS {
            "has more than 248 segments, the most that a root can take"
        } else if root.split('/').skip(1).any(continues_another_root) {
            "has a segment after the first that is all digits or \"meta\", as in the keys of a shorter root"
        } else {
            return Ok(Self { root });
        };
        Err(ObjectStoreError::InvalidKey { key: root, reason })
    }

    /// The root that every key of the layout starts with, without a trailing
    /// `/`.
    #[must_use]
    pub fn root(&self) -> &str {
        &self.root
    }

    /// The listing prefix of every segment object of the incarnation, with a
    /// trailing `/`.
    #[must_use]
    pub fn incarnation_prefix(&self, prefix: &ObjectPrefix) -> String {
        format!(
            "{}/{}/{}/{}/{}/",
            self.root,
            prefix.stream_id,
            prefix.topic_id,
            prefix.partition_id,
            prefix.created_revision
        )
    }

    /// The key of a segment object: the incarnation prefix, then the start
    /// offset in 20 digits and the object's extension.
    #[must_use]
    pub fn segment_key(&self, key: &SegmentKey) -> String {
        format!(
            "{}{:0width$}.{}",
            self.incarnation_prefix(&key.prefix),
            key.start_offset,
            key.object.extension(),
            width = U64_DIGITS
        )
    }

    /// The key of a long-term segment object: the incarnation prefix, then
    /// the start and the end offset in 20 digits each and the object's
    /// extension.
    #[must_use]
    pub fn long_term_key(&self, key: &LongTermKey) -> String {
        format!(
            "{}{:0width$}-{:0width$}.{}",
            self.incarnation_prefix(&key.prefix),
            key.start_offset,
            key.end_offset,
            key.object.extension(),
            width = U64_DIGITS
        )
    }

    /// The key of the manifest of the incarnation, under the `meta` segment
    /// of the root.
    #[must_use]
    pub fn manifest_key(&self, prefix: &ObjectPrefix) -> String {
        format!(
            "{}/{META}/{}/{}/{}/{}/{MANIFEST}",
            self.root,
            prefix.stream_id,
            prefix.topic_id,
            prefix.partition_id,
            prefix.created_revision
        )
    }

    /// The listing prefix of the versions of the manifest of the incarnation
    /// that [`Self::manifest_version_key`] builds, with a trailing `/`.
    #[must_use]
    pub fn manifest_versions_prefix(&self, prefix: &ObjectPrefix) -> String {
        format!(
            "{}/{META}/{}/{}/{}/{}/",
            self.root,
            prefix.stream_id,
            prefix.topic_id,
            prefix.partition_id,
            prefix.created_revision
        )
    }

    /// The key of `version` of a manifest of the incarnation that is stored
    /// once per version, by a create-only put, so a writer that read an older
    /// version cannot replace a newer one. The highest version is current.
    #[must_use]
    pub fn manifest_version_key(&self, prefix: &ObjectPrefix, version: u64) -> String {
        format!(
            "{}{MANIFEST_VERSION}{version:0width$}.{MANIFEST_VERSION_EXTENSION}",
            self.manifest_versions_prefix(prefix),
            width = U64_DIGITS
        )
    }

    /// The incarnation and the version that a key of
    /// [`Self::manifest_version_key`] names, `None` for any other key.
    #[must_use]
    pub fn parse_manifest_version_key(&self, key: &str) -> Option<(ObjectPrefix, u64)> {
        let mut parts = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .strip_prefix(META)?
            .strip_prefix('/')?
            .split('/');
        let prefix = ObjectPrefix {
            stream_id: parse_id(parts.next()?)?,
            topic_id: parse_id(parts.next()?)?,
            partition_id: parse_id(parts.next()?)?,
            created_revision: parse_id(parts.next()?)?,
        };
        let version = parts
            .next()?
            .strip_prefix(MANIFEST_VERSION)?
            .strip_suffix(MANIFEST_VERSION_EXTENSION)?
            .strip_suffix('.')
            .and_then(parse_offset)?;
        parts.next().is_none().then_some((prefix, version))
    }

    /// The key of the marker that the removal of the incarnation's objects
    /// stores before it deletes any of them, beside the versions of its
    /// manifest. No version key is this key.
    #[must_use]
    pub fn removal_marker_key(&self, prefix: &ObjectPrefix) -> String {
        format!("{}{REMOVAL_MARKER}", self.manifest_versions_prefix(prefix))
    }

    /// The incarnation that a key of [`Self::removal_marker_key`] names,
    /// `None` for any other key.
    #[must_use]
    pub fn parse_removal_marker_key(&self, key: &str) -> Option<ObjectPrefix> {
        let mut parts = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .strip_prefix(META)?
            .strip_prefix('/')?
            .split('/');
        let prefix = ObjectPrefix {
            stream_id: parse_id(parts.next()?)?,
            topic_id: parse_id(parts.next()?)?,
            partition_id: parse_id(parts.next()?)?,
            created_revision: parse_id(parts.next()?)?,
        };
        (parts.next()? == REMOVAL_MARKER && parts.next().is_none()).then_some(prefix)
    }

    /// The listing prefix of the manifests of every partition incarnation of
    /// one stream, with a trailing `/`. It holds no topic object, fresh
    /// object or identity object, whose keys go on with a word, not an id.
    #[must_use]
    pub fn stream_manifests_prefix(&self, stream_id: u64) -> String {
        format!("{}/{META}/{stream_id}/", self.root)
    }

    /// The partition incarnation whose manifest a listed key names, or `None`
    /// when this layout did not build the key for a manifest. Parsing is
    /// strict, as for [`Self::parse_segment_key`].
    #[must_use]
    pub fn parse_manifest_key(&self, key: &str) -> Option<ObjectPrefix> {
        let mut parts = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .strip_prefix(META)?
            .strip_prefix('/')?
            .split('/');
        let prefix = ObjectPrefix {
            stream_id: parse_id(parts.next()?)?,
            topic_id: parse_id(parts.next()?)?,
            partition_id: parse_id(parts.next()?)?,
            created_revision: parse_id(parts.next()?)?,
        };
        (parts.next()? == MANIFEST && parts.next().is_none()).then_some(prefix)
    }

    /// Whether `key` is a key of the root that is not an object of a
    /// segment: a manifest, the identity object, a fresh object, a geo topic
    /// object, positions or a recovery record.
    #[must_use]
    pub fn is_meta_key(&self, key: &str) -> bool {
        key.strip_prefix(self.root.as_str())
            .and_then(|rest| rest.strip_prefix('/'))
            .and_then(|rest| rest.strip_prefix(META))
            .is_some_and(|rest| rest.starts_with('/'))
    }

    /// The key of the store identity object, which names the cluster that
    /// owns the root. No other root can continue with `meta`, and no id is
    /// `identity`, so no other key of any root is this key.
    #[must_use]
    pub fn identity_key(&self) -> String {
        format!("{}/{META}/{IDENTITY}", self.root)
    }

    /// The key of the object that the checks of conditional writes of
    /// `replica` put and delete, see [`crate::check_conditional_writes`]. No
    /// id of a stream is `probes`, so no manifest key is under it.
    #[must_use]
    pub fn probe_key(&self, replica: u8) -> String {
        format!("{}/{META}/{PROBES}/{replica:02x}", self.root)
    }

    /// The probe key that a recovery by `successor_cluster_uid` uses, see
    /// [`crate::check_conditional_writes_for_recovery`]. Every successor of a
    /// lost cluster probes as its own replica 0, so the key names the
    /// successor as well, and two successors never race on one key. The
    /// 32-digit cluster uid keeps it apart from the two-digit replica keys.
    #[must_use]
    pub fn recovery_probe_key(&self, successor_cluster_uid: u128, replica: u8) -> String {
        format!(
            "{}/{META}/{PROBES}/{successor_cluster_uid:032x}-{replica:02x}",
            self.root
        )
    }

    /// The key of the fresh object `object_id`: an object that holds the
    /// messages of batches whose partitions commit where they sit in it.
    ///
    /// Fresh objects live under `meta`, which no other root can continue
    /// with. No id of a stream is `fresh`, so no manifest key is under
    /// [`Self::fresh_prefix`].
    ///
    /// The key names the replica and the shard that wrote the object before
    /// the id, which names them again. So one listing returns the objects of
    /// one replica, which is what the replica that deletes them asks for, and
    /// each shard writes into a directory of its own.
    #[must_use]
    pub fn fresh_key(&self, object_id: u128) -> String {
        let id = FreshObjectId::from_raw(object_id);
        format!(
            "{}{object_id:0width$x}",
            self.fresh_shard_prefix(id.replica(), id.shard()),
            width = FRESH_ID_DIGITS
        )
    }

    /// The listing prefix of the fresh objects that `replica` wrote on any
    /// of its shards, with a trailing `/`.
    #[must_use]
    pub fn fresh_replica_prefix(&self, replica: u8) -> String {
        format!("{}{replica:02x}/", self.fresh_prefix())
    }

    /// The listing prefix of the fresh objects that `shard` of `replica`
    /// wrote, with a trailing `/`.
    #[must_use]
    pub fn fresh_shard_prefix(&self, replica: u8, shard: u16) -> String {
        format!("{}{shard:04x}/", self.fresh_replica_prefix(replica))
    }

    /// The listing prefix of every fresh object of the root, with a trailing
    /// `/`.
    #[must_use]
    pub fn fresh_prefix(&self) -> String {
        format!("{}/{META}/{FRESH}/", self.root)
    }

    /// The id of the fresh object that a listed key names, or `None` when
    /// this layout did not build the key for one. Parsing is strict, so only
    /// a key that [`Self::fresh_key`] builds again byte for byte parses.
    #[must_use]
    pub fn parse_fresh_key(&self, key: &str) -> Option<u128> {
        let name = key.strip_prefix(self.fresh_prefix().as_str())?;
        let id = name.get(FRESH_REPLICA_DIGITS + 1 + FRESH_SHARD_DIGITS + 1..)?;
        let lowercase_hex = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
        let id = (id.len() == FRESH_ID_DIGITS && id.bytes().all(lowercase_hex))
            .then(|| u128::from_str_radix(id, 16).ok())
            .flatten()?;
        (self.fresh_key(id) == key).then_some(id)
    }

    /// The listing prefix of the parts that uploads in parts keep as objects
    /// of their own until they complete, with a trailing `/`.
    ///
    /// They live under `meta`, which no other root can continue with, and no
    /// id of a stream is `uploads`, so no manifest key is under it. The sweep
    /// of orphans takes them for metadata and leaves them alone, and no
    /// reader of the root or of a peer's root takes them for data: each
    /// listing of data asks for a prefix of its own, and they fall under none.
    #[must_use]
    pub fn uploads_prefix(&self) -> String {
        format!("{}/{META}/{UPLOADS}/", self.root)
    }

    /// The prefix of the parts of the upload `upload_id`, with a trailing
    /// `/`. Part `number` is under it, see [`Self::upload_part_key`].
    #[must_use]
    pub fn upload_prefix(&self, upload_id: u128) -> String {
        format!(
            "{}{upload_id:0width$x}/",
            self.uploads_prefix(),
            width = UPLOAD_ID_DIGITS
        )
    }

    /// The key of part `number` of the upload `upload_id`: the
    /// [`Self::upload_prefix`] of the upload, then the number.
    #[must_use]
    pub fn upload_part_key(&self, upload_id: u128, number: u32) -> String {
        format!(
            "{}{number:0width$}",
            self.upload_prefix(upload_id),
            width = PART_NUMBER_DIGITS
        )
    }

    /// The upload and the part number that a listed key names, or `None` when
    /// this layout did not build the key for a part. Parsing is strict, as for
    /// [`Self::parse_fresh_key`].
    #[must_use]
    pub fn parse_upload_part_key(&self, key: &str) -> Option<(u128, u32)> {
        let (id, number) = key
            .strip_prefix(self.uploads_prefix().as_str())?
            .split_once('/')?;
        let lowercase_hex = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
        let upload_id = (id.len() == UPLOAD_ID_DIGITS && id.bytes().all(lowercase_hex))
            .then(|| u128::from_str_radix(id, 16).ok())
            .flatten()?;
        let number = (number.len() == PART_NUMBER_DIGITS
            && number.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| number.parse().ok())
        .flatten()?;
        (self.upload_part_key(upload_id, number) == key).then_some((upload_id, number))
    }

    /// Whether this layout builds `key`: an object of a segment or of a
    /// long-term segment, or a key that [`Self::is_meta_key`] takes, which no
    /// other root can continue with. A longer root shares every listing
    /// prefix of this one, and its keys fail this test.
    #[must_use]
    pub fn owns_key(&self, key: &str) -> bool {
        self.parse_segment_key(key).is_some()
            || self.parse_long_term_key(key).is_some()
            || self.is_meta_key(key)
    }

    /// The layout of the copy that this cluster keeps of the published data
    /// of the geo peer `origin`: `{root}/meta/peers/{origin}`. Below it the
    /// keys are the peer's own, built by the same layout, so a reader of the
    /// peer's root reads the copy with this one in its place.
    ///
    /// The copy lives under `meta`, so a reader of this root takes its keys
    /// for metadata of no partition here. No stream id is `peers`, so no
    /// manifest key of this root is under it.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidKey`] when `origin` is not one segment of a
    /// key, or when the copy root leaves no room for the longest key under it.
    pub fn peer_copy_root(&self, origin: &str) -> Result<Self, ObjectStoreError> {
        let root = format!("{}/{META}/{PEERS}/{origin}", self.root);
        validate_key(&root)?;
        let reason = if origin.is_empty() || origin.contains('/') {
            "names an origin that is not one segment of a key"
        } else if root.len() > MAX_ROOT_LEN {
            "is longer than 892 bytes, the most that a root can take"
        } else if root.split('/').count() > MAX_ROOT_SEGMENTS {
            "has more than 248 segments, the most that a root can take"
        } else {
            return Ok(Self { root });
        };
        Err(ObjectStoreError::InvalidKey { key: root, reason })
    }

    /// The listing prefix of every copy of a geo peer under the root, with a
    /// trailing `/`.
    #[must_use]
    pub fn peer_copies_prefix(&self) -> String {
        format!("{}/{META}/{PEERS}/", self.root)
    }

    /// The listing prefix of the manifests under the root, with a trailing
    /// `/`. It holds every manifest key that [`Self::manifest_key`] builds,
    /// and other objects of `meta` too.
    #[must_use]
    pub fn meta_prefix(&self) -> String {
        format!("{}/{META}/", self.root)
    }

    /// The listing prefix of what the recovery of the cluster
    /// `retired_cluster_uid` stored under the root, with a trailing `/`. No
    /// id of a stream is `recovery`, so no manifest key is under it.
    #[must_use]
    pub fn recovery_prefix(&self, retired_cluster_uid: u128) -> String {
        format!(
            "{}/{META}/{RECOVERY}/{retired_cluster_uid:0width$x}/",
            self.root,
            width = FRESH_ID_DIGITS
        )
    }

    /// The key of the record that retires the cluster `retired_cluster_uid`,
    /// see [`crate::RecoveryRecord`].
    #[must_use]
    pub fn recovery_key(&self, retired_cluster_uid: u128) -> String {
        format!(
            "{}{RECOVERY_RECORD}",
            self.recovery_prefix(retired_cluster_uid)
        )
    }

    /// The listing prefix of the plans and tail pages that the cluster
    /// `successor_cluster_uid` stored in a recovery, with a trailing `/`. Two
    /// clusters that recover the same retired cluster write under prefixes
    /// of their own, so the one that loses cannot replace what the other's
    /// record leads to. No id of a stream is `recovered`, so no manifest key
    /// is under it.
    #[must_use]
    pub fn recovered_prefix(&self, successor_cluster_uid: u128) -> String {
        format!(
            "{}/{META}/{RECOVERED}/{successor_cluster_uid:0width$x}/",
            self.root,
            width = FRESH_ID_DIGITS
        )
    }

    /// The key of what the recovery by `successor_cluster_uid` took of the
    /// partition incarnation `prefix`. Its ids are in hex, so the key is no
    /// longer than a long-term segment's.
    #[must_use]
    pub fn recovery_plan_key(&self, successor_cluster_uid: u128, prefix: &ObjectPrefix) -> String {
        format!(
            "{}{:x}-{:x}-{:x}-{:x}",
            self.recovered_prefix(successor_cluster_uid),
            prefix.stream_id,
            prefix.topic_id,
            prefix.partition_id,
            prefix.created_revision
        )
    }

    /// The key of the tail page `page` that the attempt `attempt` of the
    /// recovery by `successor_cluster_uid` stored. Each attempt writes keys
    /// of its own, which its plan names, so no later put changes a page that
    /// a stored plan lists. The page index, a `u32` at most, is in hex.
    #[must_use]
    pub fn recovery_tail_key(
        &self,
        successor_cluster_uid: u128,
        attempt: u128,
        page: usize,
    ) -> String {
        format!(
            "{}{attempt:0width$x}.tail-{page:08x}",
            self.recovered_prefix(successor_cluster_uid),
            width = FRESH_ID_DIGITS
        )
    }

    /// The key of the summary that the recovery by `successor_cluster_uid`
    /// stores before its record, under its own prefix, so a cluster that
    /// loses the record race never replaces the winner's copy, and a retry of
    /// the winner can publish its copy again under
    /// [`Self::recovery_report_key`]. No plan key is `report.json`, since
    /// plan keys join four hex ids with `-`.
    #[must_use]
    pub fn recovery_staged_report_key(&self, successor_cluster_uid: u128) -> String {
        format!(
            "{}{RECOVERY_REPORT}",
            self.recovered_prefix(successor_cluster_uid)
        )
    }

    /// The key of the summary that the recovery of `retired_cluster_uid`
    /// wrote for operators.
    #[must_use]
    pub fn recovery_report_key(&self, retired_cluster_uid: u128) -> String {
        format!(
            "{}{RECOVERY_REPORT}",
            self.recovery_prefix(retired_cluster_uid)
        )
    }

    /// The listing prefix of every geo topic object under the root, with a
    /// trailing `/`.
    #[must_use]
    pub fn topics_prefix(&self) -> String {
        format!("{}/{META}/{TOPICS}/", self.root)
    }

    /// The listing prefix of the geo topic objects of one stream, with a
    /// trailing `/`.
    #[must_use]
    pub fn stream_topics_prefix(&self, stream_id: u64) -> String {
        format!("{}{stream_id}/", self.topics_prefix())
    }

    /// The key of the object that describes a geo topic incarnation to the
    /// clusters that read this store.
    #[must_use]
    pub fn topic_key(&self, key: &TopicKey) -> String {
        format!(
            "{}{}/{}",
            self.stream_topics_prefix(key.stream_id),
            key.topic_id,
            key.created_revision
        )
    }

    /// The geo topic incarnation that a listed key names, or `None` when
    /// this layout did not build the key for a geo topic object. Parsing is
    /// strict, as for [`Self::parse_segment_key`].
    #[must_use]
    pub fn parse_topic_key(&self, key: &str) -> Option<TopicKey> {
        let mut parts = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .strip_prefix(META)?
            .strip_prefix('/')?
            .strip_prefix(TOPICS)?
            .strip_prefix('/')?
            .split('/');
        let topic = TopicKey {
            stream_id: parse_id(parts.next()?)?,
            topic_id: parse_id(parts.next()?)?,
            created_revision: parse_id(parts.next()?)?,
        };
        parts.next().is_none().then_some(topic)
    }

    /// The listing prefix of every positions object under the root, with a
    /// trailing `/`. No id of a stream is `positions`, so no manifest key is
    /// under it.
    #[must_use]
    pub fn positions_prefix(&self) -> String {
        format!("{}/{META}/{POSITIONS}/", self.root)
    }

    /// The key of the positions that one node keeps of one log. The three ids
    /// and the replica share one segment, as a recovery plan's ids do, so the
    /// key has no more segments than a long-term segment's.
    #[must_use]
    pub fn positions_key(&self, key: &PositionsKey) -> String {
        format!(
            "{}{}/{}-{}-{}-{}",
            self.positions_prefix(),
            key.log.origin,
            key.log.stream_id,
            key.log.topic_id,
            key.log.created_revision,
            key.replica
        )
    }

    /// The log and node whose positions a listed key names, or `None` when
    /// this layout did not build the key for a positions object. Parsing is
    /// strict, so only a key that [`Self::positions_key`] builds again byte
    /// for byte parses.
    #[must_use]
    pub fn parse_positions_key(&self, key: &str) -> Option<PositionsKey> {
        let (origin, ids) = key
            .strip_prefix(self.positions_prefix().as_str())?
            .split_once('/')?;
        let mut ids = ids.split('-');
        let parsed = PositionsKey {
            log: GeoLog {
                origin: origin.to_owned(),
                stream_id: parse_id(ids.next()?)?,
                topic_id: parse_id(ids.next()?)?,
                created_revision: parse_id(ids.next()?)?,
            },
            replica: u8::try_from(parse_id(ids.next()?)?).ok()?,
        };
        (ids.next().is_none() && self.positions_key(&parsed) == key).then_some(parsed)
    }

    /// The listing prefix of the peers that pulled any `geo_link` topic over
    /// a link, with a trailing `/`. No id of a stream is `pullers`, so no
    /// manifest key is under it.
    #[must_use]
    pub fn pullers_prefix(&self) -> String {
        format!("{}/{META}/{PULLERS}/", self.root)
    }

    /// The listing prefix of the peers that pulled the `geo_link` topic
    /// incarnation `key` over a link, with a trailing `/`, under
    /// [`Self::pullers_prefix`].
    #[must_use]
    pub fn topic_pullers_prefix(&self, key: &TopicKey) -> String {
        format!(
            "{}{}-{}-{}/",
            self.pullers_prefix(),
            key.stream_id,
            key.topic_id,
            key.created_revision
        )
    }

    /// The key of the record that the peer `origin` pulled the `geo_link`
    /// topic incarnation `key` over a link, see
    /// [`crate::record_puller`].
    #[must_use]
    pub fn puller_key(&self, key: &TopicKey, origin: &str) -> String {
        format!("{}{origin}", self.topic_pullers_prefix(key))
    }

    /// The topic incarnation and the peer that a listed key names, or `None`
    /// when this layout did not build the key for a record of a puller.
    /// Parsing is strict, so only a key that [`Self::puller_key`] builds
    /// again byte for byte parses.
    #[must_use]
    pub fn parse_puller_key(&self, key: &str) -> Option<(TopicKey, String)> {
        let (ids, origin) = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .strip_prefix(META)?
            .strip_prefix('/')?
            .strip_prefix(PULLERS)?
            .strip_prefix('/')?
            .split_once('/')?;
        let mut ids = ids.split('-');
        let topic = TopicKey {
            stream_id: parse_id(ids.next()?)?,
            topic_id: parse_id(ids.next()?)?,
            created_revision: parse_id(ids.next()?)?,
        };
        (ids.next().is_none()
            && !origin.is_empty()
            && !origin.contains('/')
            && self.puller_key(&topic, origin) == key)
            .then(|| (topic, origin.to_owned()))
    }

    /// The segment object that a listed key names, or `None` when this layout
    /// did not build the key for a segment, as for a manifest or a key under
    /// another root. Parsing is strict, so only a key that
    /// [`Self::segment_key`] builds again byte for byte parses.
    #[must_use]
    pub fn parse_segment_key(&self, key: &str) -> Option<SegmentKey> {
        let (prefix, stem, object) = self.parse_incarnation_object(key)?;
        Some(SegmentKey {
            prefix,
            start_offset: parse_offset(stem)?,
            object,
        })
    }

    /// The long-term segment object that a listed key names, or `None` when
    /// this layout did not build the key for one, as for the key of a
    /// segment that names only its start. Parsing is strict, so only a key
    /// that [`Self::long_term_key`] builds again byte for byte parses, and
    /// only one whose segment does not end before it starts.
    #[must_use]
    pub fn parse_long_term_key(&self, key: &str) -> Option<LongTermKey> {
        let (prefix, stem, object) = self.parse_incarnation_object(key)?;
        let (start_offset, end_offset) = stem.split_once('-')?;
        let start_offset = parse_offset(start_offset)?;
        let end_offset = parse_offset(end_offset)?;
        (end_offset >= start_offset).then_some(LongTermKey {
            prefix,
            start_offset,
            end_offset,
            object,
        })
    }

    /// The incarnation, the name before the extension and the kind of an
    /// object directly under an incarnation prefix of this root.
    fn parse_incarnation_object<'key>(
        &self,
        key: &'key str,
    ) -> Option<(ObjectPrefix, &'key str, SegmentObject)> {
        let mut parts = key
            .strip_prefix(self.root.as_str())?
            .strip_prefix('/')?
            .split('/');
        let prefix = ObjectPrefix {
            stream_id: parse_id(parts.next()?)?,
            topic_id: parse_id(parts.next()?)?,
            partition_id: parse_id(parts.next()?)?,
            created_revision: parse_id(parts.next()?)?,
        };
        let (stem, extension) = parts.next()?.split_once('.')?;
        if parts.next().is_some() {
            return None;
        }
        let object = SegmentObject::ALL
            .into_iter()
            .find(|object| object.extension() == extension)?;
        Some((prefix, stem, object))
    }
}

/// Whether a root segment can follow a shorter root in its own keys, where
/// only ids and `meta` come.
fn continues_another_root(segment: &str) -> bool {
    segment == META || segment.bytes().all(|byte| byte.is_ascii_digit())
}

/// An id as [`KeyLayout`] writes it: decimal, with no sign and no leading
/// zero.
fn parse_id(part: &str) -> Option<u64> {
    let canonical = part == "0" || part.bytes().next().is_some_and(|first| first != b'0');
    if canonical && part.bytes().all(|byte| byte.is_ascii_digit()) {
        part.parse().ok()
    } else {
        None
    }
}

/// An offset as [`KeyLayout`] writes it: exactly 20 decimal digits.
fn parse_offset(stem: &str) -> Option<u64> {
    if stem.len() == U64_DIGITS && stem.bytes().all(|byte| byte.is_ascii_digit()) {
        stem.parse().ok()
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{MAX_KEY_SEGMENT_LEN, validate_prefix};

    const PREFIX: ObjectPrefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 22,
        partition_id: 0,
        created_revision: 4096,
    };

    fn layout() -> KeyLayout {
        KeyLayout::new("tenant/iggy").unwrap()
    }

    #[test]
    fn given_a_manifest_version_when_building_its_key_should_parse_back_and_sort_by_version() {
        let copy = layout().peer_copy_root("dc-b").unwrap();
        let first = copy.manifest_version_key(&PREFIX, 9);
        let second = copy.manifest_version_key(&PREFIX, 10);

        assert_eq!(
            first,
            "tenant/iggy/meta/peers/dc-b/meta/1/22/0/4096/manifest-00000000000000000009.bin"
        );
        assert!(first.starts_with(&copy.manifest_versions_prefix(&PREFIX)));
        assert!(first < second, "keys list in version order");
        assert_eq!(copy.parse_manifest_version_key(&first), Some((PREFIX, 9)));
        assert_eq!(copy.parse_manifest_version_key(&second), Some((PREFIX, 10)));
        assert_eq!(
            copy.parse_manifest_version_key(&copy.manifest_key(&PREFIX)),
            None
        );
        assert_eq!(copy.parse_manifest_key(&first), None);
        assert_eq!(layout().parse_manifest_version_key(&first), None);
        assert_eq!(
            copy.parse_manifest_version_key(&format!("{first}.tmp")),
            None
        );
    }

    #[test]
    fn given_a_removal_marker_when_building_its_key_should_parse_back_and_never_as_a_version() {
        let copy = layout().peer_copy_root("dc-b").unwrap();
        let marker = copy.removal_marker_key(&PREFIX);

        assert_eq!(
            marker,
            "tenant/iggy/meta/peers/dc-b/meta/1/22/0/4096/removing"
        );
        assert!(marker.starts_with(&copy.manifest_versions_prefix(&PREFIX)));
        assert_eq!(copy.parse_removal_marker_key(&marker), Some(PREFIX));
        assert_eq!(copy.parse_manifest_version_key(&marker), None);
        assert_eq!(copy.parse_manifest_key(&marker), None);
        assert_eq!(
            copy.parse_removal_marker_key(&copy.manifest_version_key(&PREFIX, 1)),
            None
        );
        assert_eq!(layout().parse_removal_marker_key(&marker), None);
    }

    #[test]
    fn given_a_peer_copy_root_when_building_keys_should_keep_the_peers_layout_under_meta() {
        let copy = layout().peer_copy_root("dc-b").unwrap();
        let long_term = LongTermKey {
            prefix: PREFIX,
            start_offset: 0,
            end_offset: 9,
            object: SegmentObject::Log,
        };

        assert_eq!(copy.root(), "tenant/iggy/meta/peers/dc-b");
        assert_eq!(
            copy.long_term_key(&long_term),
            "tenant/iggy/meta/peers/dc-b/1/22/0/4096/00000000000000000000-00000000000000000009.log"
        );
        assert_eq!(
            copy.manifest_key(&PREFIX),
            "tenant/iggy/meta/peers/dc-b/meta/1/22/0/4096/manifest.bin"
        );
        assert_eq!(
            copy.parse_manifest_key(&copy.manifest_key(&PREFIX)),
            Some(PREFIX)
        );
        assert!(
            copy.manifest_key(&PREFIX)
                .starts_with(&layout().peer_copies_prefix())
        );
        // The own root takes every key of the copy for metadata of no
        // partition here.
        for key in [copy.long_term_key(&long_term), copy.manifest_key(&PREFIX)] {
            assert!(layout().is_meta_key(&key), "{key}");
            assert_eq!(layout().parse_long_term_key(&key), None, "{key}");
            assert_eq!(layout().parse_manifest_key(&key), None, "{key}");
        }
        for origin in ["", "dc/b"] {
            assert!(layout().peer_copy_root(origin).is_err(), "{origin:?}");
        }
        let segment = "a".repeat(MAX_KEY_SEGMENT_LEN);
        let long_root = KeyLayout::new(format!(
            "{segment}/{segment}/{segment}/{segment}/{}",
            "a".repeat(75)
        ))
        .unwrap();
        assert!(long_root.peer_copy_root("dc-b").is_err());
    }

    #[test]
    fn given_segment_when_building_keys_should_follow_rfc_layout() {
        let log = SegmentKey {
            prefix: PREFIX,
            start_offset: 1_000,
            object: SegmentObject::Log,
        };
        let index = SegmentKey {
            object: SegmentObject::Index,
            ..log
        };

        assert_eq!(
            layout().segment_key(&log),
            "tenant/iggy/1/22/0/4096/00000000000000001000.log"
        );
        assert_eq!(
            layout().segment_key(&index),
            "tenant/iggy/1/22/0/4096/00000000000000001000.index"
        );
        assert_eq!(
            layout().incarnation_prefix(&PREFIX),
            "tenant/iggy/1/22/0/4096/"
        );
        assert_eq!(
            layout().manifest_key(&PREFIX),
            "tenant/iggy/meta/1/22/0/4096/manifest.bin"
        );
        assert_eq!(layout().identity_key(), "tenant/iggy/meta/identity");
    }

    const TOPIC: TopicKey = TopicKey {
        stream_id: 1,
        topic_id: 22,
        created_revision: 4096,
    };

    #[test]
    fn given_topic_when_building_keys_should_group_them_by_stream() {
        let layout = layout();

        assert_eq!(layout.topics_prefix(), "tenant/iggy/meta/topics/");
        assert_eq!(layout.stream_topics_prefix(1), "tenant/iggy/meta/topics/1/");
        assert_eq!(
            layout.topic_key(&TOPIC),
            "tenant/iggy/meta/topics/1/22/4096"
        );
        assert!(validate_prefix(&layout.topics_prefix()).is_ok());
        assert!(validate_prefix(&layout.stream_topics_prefix(u64::MAX)).is_ok());
        assert!(
            layout
                .topic_key(&TOPIC)
                .starts_with(&layout.stream_topics_prefix(TOPIC.stream_id))
        );
        assert_eq!(
            TOPIC.partition_prefix(3),
            ObjectPrefix {
                partition_id: 3,
                ..PREFIX
            }
        );
    }

    #[test]
    fn given_built_positions_keys_when_parsing_should_round_trip_and_refuse_others() {
        let layout = layout();
        let longest_root = KeyLayout::new(root_of_len(MAX_ROOT_LEN)).unwrap();
        let deepest_root =
            KeyLayout::new(format!("{}r", "r/".repeat(MAX_ROOT_SEGMENTS - 1))).unwrap();
        for (origin, id, replica) in [("dc-a", 0, 0), ("a".repeat(32).as_str(), u64::MAX, 255)] {
            let key = PositionsKey {
                log: GeoLog {
                    origin: origin.to_owned(),
                    stream_id: id,
                    topic_id: 22,
                    created_revision: id,
                },
                replica,
            };
            let built = layout.positions_key(&key);

            assert!(validate_key(&built).is_ok(), "{built}");
            assert!(validate_key(&longest_root.positions_key(&key)).is_ok());
            assert!(validate_key(&deepest_root.positions_key(&key)).is_ok());
            assert!(built.starts_with(&layout.positions_prefix()));
            assert_eq!(layout.parse_positions_key(&built), Some(key), "{built}");
            assert_eq!(layout.parse_manifest_key(&built), None);
            assert_eq!(layout.parse_topic_key(&built), None);
        }
        assert_eq!(layout.positions_prefix(), "tenant/iggy/meta/positions/");
        for key in [
            "tenant/iggy/meta/positions/dc-a/1-2-3",
            "tenant/iggy/meta/positions/dc-a/1-2-3-4-5",
            "tenant/iggy/meta/positions/dc-a/1-2-03-4",
            "tenant/iggy/meta/positions/dc-a/1-2-3-256",
            "tenant/iggy/meta/positions/dc-a/x/1-2-3-4",
            "tenant/iggy/meta/positions/1-2-3-4",
            "tenant/iggy2/meta/positions/dc-a/1-2-3-4",
        ] {
            assert_eq!(layout.parse_positions_key(key), None, "{key}");
        }
    }

    #[test]
    fn given_built_puller_keys_when_parsing_should_round_trip_and_refuse_others() {
        let layout = layout();
        let longest_root = KeyLayout::new(root_of_len(MAX_ROOT_LEN)).unwrap();
        for (origin, id) in [("dc-c", 0), ("a".repeat(32).as_str(), u64::MAX)] {
            let topic = TopicKey {
                stream_id: id,
                topic_id: 22,
                created_revision: id,
            };
            let built = layout.puller_key(&topic, origin);

            assert!(validate_key(&built).is_ok(), "{built}");
            assert!(validate_key(&longest_root.puller_key(&topic, origin)).is_ok());
            assert!(built.starts_with(&layout.topic_pullers_prefix(&topic)));
            assert!(built.starts_with(&layout.pullers_prefix()));
            assert_eq!(
                layout.parse_puller_key(&built),
                Some((topic, origin.to_owned())),
                "{built}"
            );
            assert_eq!(layout.parse_manifest_key(&built), None);
            assert_eq!(layout.parse_topic_key(&built), None);
            assert_eq!(layout.parse_positions_key(&built), None);
        }
        assert_eq!(
            layout.topic_pullers_prefix(&TopicKey {
                stream_id: 1,
                topic_id: 2,
                created_revision: 3,
            }),
            "tenant/iggy/meta/pullers/1-2-3/"
        );
        for key in [
            "tenant/iggy/meta/pullers/1-2-3/",
            "tenant/iggy/meta/pullers/1-2-3/dc-c/x",
            "tenant/iggy/meta/pullers/1-2-03/dc-c",
            "tenant/iggy/meta/pullers/1-2/dc-c",
            "tenant/iggy/meta/pullers/1-2-3-4/dc-c",
            "tenant/iggy2/meta/pullers/1-2-3/dc-c",
        ] {
            assert_eq!(layout.parse_puller_key(key), None, "{key}");
        }
    }

    #[test]
    fn given_built_topic_keys_when_parsing_should_round_trip() {
        let layout = layout();
        for created_revision in [0, 1, 4096, u64::MAX] {
            let topic = TopicKey {
                created_revision,
                ..TOPIC
            };
            let key = layout.topic_key(&topic);

            assert!(validate_key(&key).is_ok(), "{key}");
            assert_eq!(layout.parse_topic_key(&key), Some(topic), "{key}");
            assert_eq!(layout.parse_segment_key(&key), None, "{key}");
        }
    }

    #[test]
    fn given_built_manifest_keys_when_parsing_should_round_trip_under_their_stream_prefix() {
        let layout = layout();
        for created_revision in [0, 1, 4096, u64::MAX] {
            let prefix = ObjectPrefix {
                created_revision,
                ..PREFIX
            };
            let key = layout.manifest_key(&prefix);

            assert_eq!(layout.parse_manifest_key(&key), Some(prefix), "{key}");
            assert!(key.starts_with(&layout.stream_manifests_prefix(prefix.stream_id)));
        }
        let fresh = layout.fresh_key(7);
        let topic = layout.topic_key(&TOPIC);
        for key in [
            layout.identity_key().as_str(),
            topic.as_str(),
            fresh.as_str(),
            "tenant/iggy/meta/1/22/0/4096",
            "tenant/iggy/meta/1/22/0/4096/manifest.bin/x",
            "tenant/iggy/meta/1/22/0/04096/manifest.bin",
            "tenant/iggy/meta/1/22/0/4096/manifest.binx",
            "tenant/iggy2/meta/1/22/0/4096/manifest.bin",
        ] {
            assert_eq!(layout.parse_manifest_key(key), None, "{key}");
        }
        for key in [layout.identity_key(), topic, fresh] {
            for stream_id in [0, 1, 7] {
                assert!(
                    !key.starts_with(&layout.stream_manifests_prefix(stream_id)),
                    "{key}"
                );
            }
        }
    }

    #[test]
    fn given_keys_layout_did_not_build_for_a_topic_when_parsing_should_return_none() {
        let layout = layout();
        let segment = layout.segment_key(&SegmentKey {
            prefix: PREFIX,
            start_offset: 1_000,
            object: SegmentObject::Log,
        });
        for key in [
            layout.identity_key().as_str(),
            layout.manifest_key(&PREFIX).as_str(),
            segment.as_str(),
            "tenant/iggy/meta/topics/1/22",
            "tenant/iggy/meta/topics/1/22/4096/",
            "tenant/iggy/meta/topics/1/22/4096/x",
            "tenant/iggy/meta/topics/01/22/4096",
            "tenant/iggy/meta/topics/1/22/+4096",
            "tenant/iggy/meta/topics/1/22/18446744073709551616",
            "tenant/iggy/meta/topic/1/22/4096",
            "tenant/iggy/b/meta/topics/1/22/4096",
            "tenant/iggy2/meta/topics/1/22/4096",
        ] {
            assert_eq!(layout.parse_topic_key(key), None, "{key}");
        }
    }

    #[test]
    fn given_a_fresh_object_id_when_building_its_key_should_pad_it_and_parse_it_back() {
        let layout = layout();
        let key = layout.fresh_key(0x1f);

        assert_eq!(
            key,
            "tenant/iggy/meta/fresh/00/0000/0000000000000000000000000000001f"
        );
        assert!(key.starts_with(&layout.fresh_prefix()));
        let written_by_ten = FreshObjectId::new(10, 2, 3, 4).unwrap().get();
        let key_of_ten = layout.fresh_key(written_by_ten);
        assert!(key_of_ten.starts_with("tenant/iggy/meta/fresh/0a/0002/"));
        assert!(key_of_ten.starts_with(&layout.fresh_replica_prefix(10)));
        assert!(!key_of_ten.starts_with(&layout.fresh_replica_prefix(1)));
        assert_eq!(
            layout.fresh_shard_prefix(10, 2),
            "tenant/iggy/meta/fresh/0a/0002/"
        );
        assert!(!key_of_ten.starts_with(&layout.fresh_shard_prefix(10, 3)));
        assert_eq!(layout.parse_fresh_key(&key_of_ten), Some(written_by_ten));
        assert!(validate_key(&key).is_ok());
        assert_eq!(layout.parse_fresh_key(&key), Some(0x1f));
        assert_eq!(
            layout.parse_fresh_key(&layout.fresh_key(u128::MAX)),
            Some(u128::MAX)
        );
        assert_eq!(layout.parse_segment_key(&key), None);
    }

    #[test]
    fn given_keys_no_fresh_object_has_when_parsing_as_fresh_should_return_none() {
        let layout = layout();
        let other_root = KeyLayout::new("tenant/other").unwrap();

        for key in [
            layout.identity_key(),
            layout.manifest_key(&PREFIX),
            other_root.fresh_key(1),
            "tenant/iggy/meta/fresh/00/0000/1f".to_owned(),
            "tenant/iggy/meta/fresh/0000000000000000000000000000001f".to_owned(),
            "tenant/iggy/meta/fresh/00/0000000000000000000000000000001f".to_owned(),
            "tenant/iggy/meta/fresh/00/0000/0000000000000000000000000000001F".to_owned(),
            "tenant/iggy/meta/fresh/00/0000/0000000000000000000000000000001f/x".to_owned(),
            "tenant/iggy/meta/fresh/00/0000/+000000000000000000000000000001f".to_owned(),
            // The id says replica 0 wrote it.
            "tenant/iggy/meta/fresh/01/0000/0000000000000000000000000000001f".to_owned(),
            "tenant/iggy/meta/fresh/0A/0000/0000000000000000000000000000001f".to_owned(),
            // The id says shard 0 wrote it.
            "tenant/iggy/meta/fresh/00/0001/0000000000000000000000000000001f".to_owned(),
        ] {
            assert_eq!(layout.parse_fresh_key(&key), None, "{key}");
        }
    }

    #[test]
    fn given_keys_of_the_root_when_matching_meta_keys_should_take_only_those_outside_segments() {
        let layout = layout();
        let segment = layout.segment_key(&SegmentKey {
            prefix: PREFIX,
            start_offset: 1_000,
            object: SegmentObject::Log,
        });
        let long_term = layout.long_term_key(&LongTermKey {
            prefix: PREFIX,
            start_offset: 1_000,
            end_offset: 1_999,
            object: SegmentObject::Index,
        });

        for key in [
            layout.manifest_key(&PREFIX),
            layout.identity_key(),
            layout.fresh_key(7),
            layout.topic_key(&TOPIC),
            layout.recovery_key(7),
            "tenant/iggy/meta/notes".to_owned(),
        ] {
            assert!(layout.is_meta_key(&key), "{key}");
        }
        for key in [
            segment,
            long_term,
            "tenant/iggy/meta".to_owned(),
            "tenant/iggy/metadata/1".to_owned(),
            "tenant/iggymeta/1".to_owned(),
            "tenant/other/meta/1".to_owned(),
        ] {
            assert!(!layout.is_meta_key(&key), "{key}");
        }
    }

    #[test]
    fn given_identity_key_when_parsing_as_segment_should_return_none() {
        let layout = layout();
        let key = layout.identity_key();

        assert!(validate_key(&key).is_ok(), "{key}");
        assert_eq!(layout.parse_segment_key(&key), None);
        assert_ne!(
            KeyLayout::new("tenant/iggy/b").unwrap().identity_key(),
            key,
            "a longer root has an identity key of its own"
        );
    }

    #[test]
    fn given_probe_key_when_parsing_should_be_a_meta_key_of_no_other_kind() {
        let layout = layout();
        let key = layout.probe_key(u8::MAX);

        assert!(validate_key(&key).is_ok(), "{key}");
        assert!(layout.is_meta_key(&key));
        assert_eq!(layout.parse_segment_key(&key), None);
        assert_eq!(layout.parse_long_term_key(&key), None);
        assert_eq!(layout.parse_manifest_key(&key), None);
        assert_eq!(layout.parse_fresh_key(&key), None);
        assert_ne!(key, layout.identity_key());
    }

    #[test]
    fn given_recovery_probe_keys_when_built_should_be_meta_keys_distinct_per_successor() {
        let layout = layout();
        let one = layout.recovery_probe_key(0x0b0b, 0);
        let two = layout.recovery_probe_key(0x0c0c, 0);

        assert!(validate_key(&one).is_ok(), "{one}");
        assert!(layout.is_meta_key(&one));
        assert_eq!(layout.parse_manifest_key(&one), None);
        // Each successor and the replica-only probe key stand apart.
        assert_ne!(one, two);
        assert_ne!(one, layout.probe_key(0));
    }

    #[test]
    fn given_built_keys_when_parsing_should_round_trip() {
        for start_offset in [0, 1, 1_000, u64::MAX] {
            for object in SegmentObject::ALL {
                let segment = SegmentKey {
                    prefix: PREFIX,
                    start_offset,
                    object,
                };
                let key = layout().segment_key(&segment);

                assert!(validate_key(&key).is_ok(), "{key}");
                assert_eq!(layout().parse_segment_key(&key), Some(segment), "{key}");
            }
        }
    }

    #[test]
    fn given_keys_layout_did_not_build_when_parsing_should_return_none() {
        let layout = layout();
        for key in [
            "tenant/iggy/meta/1/22/0/4096/manifest.bin",
            "tenant/iggy2/1/22/0/4096/00000000000000001000.log",
            "other/1/22/0/4096/00000000000000001000.log",
            "tenant/iggy/01/22/0/4096/00000000000000001000.log",
            "tenant/iggy/+1/22/0/4096/00000000000000001000.log",
            "tenant/iggy/1/22/00/4096/00000000000000001000.log",
            "tenant/iggy/1/22/0/4096/1000.log",
            "tenant/iggy/1/22/0/4096/000000000000000001000.log",
            "tenant/iggy/1/22/0/4096/99999999999999999999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000.timeindex",
            "tenant/iggy/1/22/0/4096/00000000000000001000.log.tmp",
            "tenant/iggy/1/22/0/4096/00000000000000001000",
            "tenant/iggy/1/22/0/4096/00000000000000001000.log/x",
            "tenant/iggy/1/22/0/00000000000000001000.log",
        ] {
            assert_eq!(layout.parse_segment_key(key), None, "{key}");
        }
    }

    #[test]
    fn given_a_long_term_segment_when_building_keys_should_name_both_offsets() {
        let log = LongTermKey {
            prefix: PREFIX,
            start_offset: 1_000,
            end_offset: 1_999,
            object: SegmentObject::Log,
        };
        let index = LongTermKey {
            object: SegmentObject::Index,
            ..log
        };

        assert_eq!(
            layout().long_term_key(&log),
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999.log"
        );
        assert_eq!(
            layout().long_term_key(&index),
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999.index"
        );
        assert!(
            layout()
                .long_term_key(&log)
                .starts_with(&layout().incarnation_prefix(&PREFIX))
        );
    }

    #[test]
    fn given_built_long_term_keys_when_parsing_should_round_trip() {
        for (start_offset, end_offset) in [(0, 0), (0, 1), (1_000, 1_999), (0, u64::MAX)] {
            for object in SegmentObject::ALL {
                let segment = LongTermKey {
                    prefix: PREFIX,
                    start_offset,
                    end_offset,
                    object,
                };
                let key = layout().long_term_key(&segment);

                assert!(validate_key(&key).is_ok(), "{key}");
                assert_eq!(layout().parse_long_term_key(&key), Some(segment), "{key}");
            }
        }
    }

    #[test]
    fn given_a_key_of_the_other_kind_when_parsing_should_return_none() {
        let layout = layout();
        for object in SegmentObject::ALL {
            let segment = layout.segment_key(&SegmentKey {
                prefix: PREFIX,
                start_offset: 1_000,
                object,
            });
            let long_term = layout.long_term_key(&LongTermKey {
                prefix: PREFIX,
                start_offset: 1_000,
                end_offset: 1_999,
                object,
            });

            assert_eq!(layout.parse_long_term_key(&segment), None, "{segment}");
            assert_eq!(layout.parse_segment_key(&long_term), None, "{long_term}");
        }
    }

    #[test]
    fn given_keys_layout_did_not_build_when_parsing_as_long_term_should_return_none() {
        let layout = layout();
        for key in [
            "tenant/iggy/meta/1/22/0/4096/manifest.bin",
            "tenant/iggy2/1/22/0/4096/00000000000000001000-00000000000000001999.log",
            "tenant/iggy/01/22/0/4096/00000000000000001000-00000000000000001999.log",
            "tenant/iggy/1/22/0/4096/1000-1999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-1999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-000000000000000001999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-99999999999999999999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000_00000000000000001999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999-00000000000000002999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-.log",
            "tenant/iggy/1/22/0/4096/-00000000000000001999.log",
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999.timeindex",
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999.log.tmp",
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999",
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000001999.log/x",
            "tenant/iggy/1/22/0/00000000000000001000-00000000000000001999.log",
            // The segment would end before it starts.
            "tenant/iggy/1/22/0/4096/00000000000000001000-00000000000000000999.log",
        ] {
            assert_eq!(layout.parse_long_term_key(key), None, "{key}");
        }
    }

    #[test]
    fn given_offsets_when_building_keys_should_sort_in_offset_order() {
        let offsets = [0, 9, 10, 999, 1_000, u64::MAX];
        let keys: Vec<String> = offsets
            .iter()
            .map(|&start_offset| {
                layout().segment_key(&SegmentKey {
                    prefix: PREFIX,
                    start_offset,
                    object: SegmentObject::Log,
                })
            })
            .collect();

        assert!(keys.is_sorted(), "{keys:?}");
    }

    const WIDEST: ObjectPrefix = ObjectPrefix {
        stream_id: u64::MAX,
        topic_id: u64::MAX,
        partition_id: u64::MAX,
        created_revision: u64::MAX,
    };

    /// A root of `len` bytes in segments of the longest length.
    fn root_of_len(len: usize) -> String {
        let segment = "r".repeat(MAX_KEY_SEGMENT_LEN);
        let mut root = String::new();
        while root.len() < len {
            if !root.is_empty() {
                root.push('/');
            }
            let segment_len = (len - root.len()).min(MAX_KEY_SEGMENT_LEN);
            root.push_str(&segment[..segment_len]);
        }
        root
    }

    fn widest_keys(layout: &KeyLayout) -> [String; 7] {
        let index = layout.long_term_key(&LongTermKey {
            prefix: WIDEST,
            start_offset: u64::MAX,
            end_offset: u64::MAX,
            object: SegmentObject::Index,
        });
        let topic = layout.topic_key(&TopicKey {
            stream_id: u64::MAX,
            topic_id: u64::MAX,
            created_revision: u64::MAX,
        });
        [
            index,
            layout.manifest_key(&WIDEST),
            topic,
            layout.recovery_plan_key(u128::MAX, &WIDEST),
            layout.recovery_tail_key(u128::MAX, u128::MAX, u32::MAX as usize),
            layout.recovery_report_key(u128::MAX),
            layout.recovery_staged_report_key(u128::MAX),
        ]
    }

    #[test]
    fn given_invalid_root_when_building_layout_should_refuse() {
        for root in ["", "iggy/", "/iggy", "a//b", ".iggy", "iggy."] {
            assert!(KeyLayout::new(root).is_err(), "{root:?}");
        }
        assert_eq!(KeyLayout::new("iggy").unwrap().root(), "iggy");
    }

    #[test]
    fn given_root_that_nests_in_another_when_building_layout_should_refuse() {
        for root in [
            "iggy/1",
            "iggy/meta",
            "iggy/1/x",
            "iggy/x/0",
            "tenant/42/iggy",
        ] {
            assert!(
                matches!(
                    KeyLayout::new(root),
                    Err(ObjectStoreError::InvalidKey { reason, .. }) if reason.contains("all digits")
                ),
                "{root:?}"
            );
        }
        for root in [
            "1",
            "meta",
            "iggy/b",
            "iggy/1a",
            "iggy/meta2",
            "tenant-42/iggy",
        ] {
            assert!(KeyLayout::new(root).is_ok(), "{root:?}");
        }
    }

    #[test]
    fn given_longest_root_when_building_widest_keys_should_keep_them_valid() {
        let root = root_of_len(MAX_ROOT_LEN);
        assert_eq!(root.len(), MAX_ROOT_LEN);
        let layout = KeyLayout::new(root).unwrap();

        let keys = widest_keys(&layout);

        assert_eq!(keys[0].len(), MAX_KEY_LEN);
        for key in keys {
            assert!(validate_key(&key).is_ok(), "{key}");
        }
    }

    #[test]
    fn given_root_past_longest_when_building_layout_should_refuse() {
        let root = root_of_len(MAX_ROOT_LEN + 1);

        assert!(matches!(
            KeyLayout::new(root),
            Err(ObjectStoreError::InvalidKey { reason, .. }) if reason.contains("892 bytes")
        ));
    }

    #[test]
    fn given_root_with_most_segments_when_building_widest_keys_should_keep_them_valid() {
        let root = format!("{}r", "r/".repeat(MAX_ROOT_SEGMENTS - 1));
        let layout = KeyLayout::new(root).unwrap();

        let keys = widest_keys(&layout);

        assert_eq!(keys[1].split('/').count(), MAX_KEY_SEGMENTS);
        for key in keys {
            assert!(validate_key(&key).is_ok(), "{key}");
        }
    }

    #[test]
    fn given_an_upload_in_parts_when_building_its_part_keys_should_parse_them_back() {
        let layout = layout();
        let key = layout.upload_part_key(0x1f, 7);

        assert_eq!(
            key,
            "tenant/iggy/meta/uploads/0000000000000000000000000000001f/00007"
        );
        assert!(key.starts_with(&layout.upload_prefix(0x1f)));
        assert!(key.starts_with(&layout.uploads_prefix()));
        assert!(layout.is_meta_key(&key));
        assert!(validate_key(&key).is_ok());
        assert_eq!(layout.parse_upload_part_key(&key), Some((0x1f, 7)));
        assert_eq!(
            layout.parse_upload_part_key(&layout.upload_part_key(u128::MAX, 32)),
            Some((u128::MAX, 32))
        );
        for other in [
            layout.fresh_key(0x1f),
            layout.identity_key(),
            KeyLayout::new("tenant/other")
                .unwrap()
                .upload_part_key(0x1f, 7),
            "tenant/iggy/meta/uploads/1f/00007".to_owned(),
            "tenant/iggy/meta/uploads/0000000000000000000000000000001F/00007".to_owned(),
            "tenant/iggy/meta/uploads/0000000000000000000000000000001f/7".to_owned(),
            "tenant/iggy/meta/uploads/0000000000000000000000000000001f/00007/x".to_owned(),
        ] {
            assert_eq!(layout.parse_upload_part_key(&other), None, "{other}");
        }
        // No reader of data or metadata takes a part for its own kind.
        assert_eq!(layout.parse_fresh_key(&key), None);
        assert_eq!(layout.parse_segment_key(&key), None);
        assert_eq!(layout.parse_long_term_key(&key), None);
        assert_eq!(layout.parse_manifest_key(&key), None);
        assert_eq!(layout.parse_topic_key(&key), None);
        assert_eq!(layout.parse_positions_key(&key), None);
    }

    #[test]
    fn given_keys_of_this_root_and_of_a_longer_one_when_asking_ownership_should_tell_them_apart() {
        let layout = layout();
        let longer = KeyLayout::new("tenant/iggy/b").unwrap();

        for owned in [
            layout.segment_key(&SegmentKey {
                prefix: PREFIX,
                start_offset: 0,
                object: SegmentObject::Log,
            }),
            layout.fresh_key(1),
            layout.identity_key(),
            layout.upload_part_key(1, 1),
            // An S3 upload that a compose left is listed under this key.
            layout
                .peer_copy_root("dc-a")
                .unwrap()
                .long_term_key(&LongTermKey {
                    prefix: PREFIX,
                    start_offset: 0,
                    end_offset: 9,
                    object: SegmentObject::Log,
                }),
        ] {
            assert!(layout.owns_key(&owned), "{owned}");
        }
        for foreign in [
            longer.segment_key(&SegmentKey {
                prefix: PREFIX,
                start_offset: 0,
                object: SegmentObject::Log,
            }),
            longer.fresh_key(1),
            "tenant/iggy/unknown".to_owned(),
        ] {
            assert!(!layout.owns_key(&foreign), "{foreign}");
        }
    }

    #[test]
    fn given_root_past_most_segments_when_building_layout_should_refuse() {
        let root = format!("{}r", "r/".repeat(MAX_ROOT_SEGMENTS));

        assert!(matches!(
            KeyLayout::new(root),
            Err(ObjectStoreError::InvalidKey { reason, .. }) if reason.contains("248 segments")
        ));
    }
}
