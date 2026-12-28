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

//! The object of a geo topic: what another cluster needs to adopt the topic,
//! for a reader that has the bucket and nothing else.
//!
//! The metadata primary of the cluster that owns the topic, its origin,
//! writes the object under [`KeyLayout::topic_key`] after the topic is
//! created. The primary of each of the topic's partitions takes no produce
//! before it reads the object back, so a reader never finds data of a topic
//! that it cannot describe. When the topic is deleted, the origin replaces
//! the object with a tombstone and keeps the topic's objects for a grace
//! period. Then it deletes them, and the tombstone last.
//!
//! All integers are little-endian. A name is its length in one byte and as
//! many bytes of UTF-8, and it is never empty:
//!
//! ```text
//! magic u64 | state u8 | cluster_uid u128 | origin
//! stream_id u64 | stream name | topic_id u64 | topic name
//! created_revision u64 | partition_count u32
//! compression u8 | max_message_size u64
//! message_expiry u64 | max_topic_size u64 | geo_mode u8
//! created_at u64 | published_at u64 | deleted_at u64 | tombstone_grace u64
//! read_cache_keys u8 | read_cache_size u64 | read_ahead u64
//! crc32c of every byte before it u32
//! ```
//!
//! `read_cache_keys` has a bit for each size that the topic sets: 1 for
//! `read_cache_size` and 2 for `read_ahead`. Zero is a value of a size that the
//! topic sets, so a size that it does not set is zero with its bit clear.
//!
//! The magic names the version. A reader refuses a magic it does not know.
//!
//! [`TopicObject::put_keeping_count`] also records the writer's applied
//! metadata revision in the object's user metadata under
//! [`TOPIC_METADATA_REVISION`] so a deposed primary from the same cluster
//! cannot overwrite a newer snapshot, while the binary body stays `IGGYTOP3`
//! for every reader.

use crate::error::ObjectStoreError;
use crate::layout::{KeyLayout, TopicKey};
use crate::store::{ObjectStore, PutBody, PutMode, PutOptions};

const MAGIC: u64 = u64::from_le_bytes(*b"IGGYTOP3");
/// User metadata key storing the writer's applied metadata revision for
/// same-cluster fencing in [`TopicObject::put_keeping_count`].
pub const TOPIC_METADATA_REVISION: &str = "metadata-revision";
/// The longest name, in bytes: the most that its one-byte length says.
pub const MAX_TOPIC_NAME_LEN: usize = u8::MAX as usize;
/// The bytes of every field but the bytes of the three names.
const FIXED_LEN: usize = 135;
const CHECKSUM_LEN: usize = size_of::<u32>();
/// The most bytes that a topic object takes: three names of the longest
/// length.
pub const MAX_TOPIC_OBJECT_LEN: usize = FIXED_LEN + 3 * MAX_TOPIC_NAME_LEN;

const LIVE: u8 = 1;
const TOMBSTONE: u8 = 2;

/// The bits of `read_cache_keys`.
const READ_CACHE_SIZE_KEY: u8 = 1;
const READ_AHEAD_KEY: u8 = 2;

/// Whether the topic still exists in its origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicState {
    /// The origin has the topic, and its objects in the store are in use.
    Live,
    /// The origin deleted the topic. The topic's objects stay in the store
    /// for a grace period after that.
    Tombstone {
        /// When the origin wrote the tombstone, in microseconds since the
        /// Unix epoch.
        deleted_at: u64,
    },
}

/// The codec of the topic's batches. A stored batch carries no codec marker,
/// so a reader needs it. The codes are those of the binary protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicCompression {
    /// The batches are stored as the producers sent them.
    None,
    /// The messages of each batch are gzip-compressed.
    Gzip,
}

impl TopicCompression {
    #[must_use]
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::None => 1,
            Self::Gzip => 2,
        }
    }

    #[must_use]
    pub(crate) const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::None),
            2 => Some(Self::Gzip),
            _ => None,
        }
    }
}

/// How a geo topic writes its messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicGeoMode {
    /// Upload first: a batch reaches the store before it commits.
    Geo,
    /// Replicate first and upload later, as a tiered topic does.
    GeoTiered,
    /// A replicated local log that tiers into this store, and that peers
    /// pull over the link between the clusters. A peer reads none of its
    /// messages from the store: the object only lets a peer that reads the
    /// store learn that the topic exists.
    GeoLink,
}

impl TopicGeoMode {
    #[must_use]
    pub(crate) const fn code(self) -> u8 {
        match self {
            Self::Geo => 1,
            Self::GeoTiered => 2,
            Self::GeoLink => 3,
        }
    }

    #[must_use]
    pub(crate) const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Geo),
            2 => Some(Self::GeoTiered),
            3 => Some(Self::GeoLink),
            _ => None,
        }
    }
}

/// What a reader of the store learns about one geo topic incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicObject {
    /// The incarnation, which also names the object's key.
    pub key: TopicKey,
    /// The `geo.origin` of the cluster that owns the topic.
    pub origin: String,
    /// The id of the cluster lifetime that owns the store, as the store
    /// identity object names it.
    pub cluster_uid: u128,
    /// The name of the topic's stream in the origin, 1 to 255 bytes of
    /// UTF-8.
    pub stream_name: String,
    /// The name of the topic in the origin, 1 to 255 bytes of UTF-8.
    pub topic_name: String,
    /// The partitions of the topic, which keep their ids in every cluster.
    pub partition_count: u32,
    /// The codec of the topic's stored batches.
    pub compression: TopicCompression,
    /// The largest wire message that the origin takes, in bytes. No batch
    /// that a reader finds is larger.
    pub max_message_size: u64,
    /// How long a message lives, in microseconds, `u64::MAX` when messages
    /// never expire.
    pub message_expiry: u64,
    /// The most bytes that the topic holds, `u64::MAX` without a limit.
    pub max_topic_size: u64,
    /// Whether a batch reaches the store before or after it commits.
    pub geo_mode: TopicGeoMode,
    /// When the origin created the topic, in microseconds since the Unix
    /// epoch, like the next timestamp.
    pub created_at: u64,
    /// When the origin built this object.
    pub published_at: u64,
    /// Whether the origin still has the topic.
    pub state: TopicState,
    /// How long the origin keeps the topic's objects after it writes the
    /// tombstone, in microseconds, as the topic sets it. Zero when the topic
    /// sets none: the `[geo] tombstone_grace` of the sweeping node applies.
    /// Readers in other datacenters do not use it.
    pub tombstone_grace: u64,
    /// The topic's `read_cache_size` in bytes, `None` when the topic sets
    /// none and each node that reads it applies its own setting. The shadow
    /// topics of the topic in other datacenters take it.
    pub read_cache_size: Option<u64>,
    /// The topic's `read_ahead` in bytes, `None` when it sets none. The
    /// shadow topics take it too.
    pub read_ahead: Option<u64>,
}

/// Why the bytes of a topic object are not a [`TopicObject`] that this build
/// reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TopicObjectError {
    /// The object ends before its fields do, or is empty. It holds the
    /// object's length.
    #[error("the topic object is {0} bytes, too short for its fields")]
    Truncated(usize),
    /// The magic names a version that this build does not read. It holds the
    /// magic.
    #[error("the topic object starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    /// The object's length is not the length of its fields and checksum.
    #[error("the topic object is {len} bytes, and its fields take {expected}")]
    WrongLength {
        /// The bytes of the object.
        len: usize,
        /// The bytes that its fields and checksum take.
        expected: usize,
    },
    /// The object's bytes do not hash to the checksum at its end.
    #[error(
        "the topic object's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}"
    )]
    ChecksumMismatch {
        /// The checksum that the object carries.
        stored: u32,
        /// The CRC32C of the bytes before it.
        computed: u32,
    },
    /// A name that is empty, longer than `MAX_TOPIC_NAME_LEN` bytes or not
    /// UTF-8. It holds the name of the field.
    #[error("the topic object's {0} is empty, longer than 255 bytes or not UTF-8")]
    InvalidName(&'static str),
    /// A field whose value this build does not know, such as a state or a
    /// codec code, or a size that is not zero without its bit in
    /// `read_cache_keys`. It holds the name of the field.
    #[error("the topic object's {0} holds a value that this build does not know")]
    InvalidField(&'static str),
    /// The object describes another topic incarnation than its key names.
    #[error("the topic object under the key of {expected:?} describes {found:?}")]
    KeyMismatch {
        /// The incarnation of the key that the object was read under.
        expected: TopicKey,
        /// The incarnation that the object describes.
        found: TopicKey,
    },
}

/// What a read of a geo topic object found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicRead {
    /// No object is under the key.
    Missing,
    /// The object under the key, which describes the topic of the key.
    Found(TopicObject),
    /// Bytes that this build cannot read as the object of the topic under
    /// the key.
    Invalid(TopicObjectError),
}

impl TopicObject {
    /// Whether the origin still has the topic.
    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(self.state, TopicState::Live)
    }

    /// This object as the tombstone that the origin writes at `deleted_at`.
    #[must_use]
    pub fn into_tombstone(self, deleted_at: u64) -> Self {
        Self {
            state: TopicState::Tombstone { deleted_at },
            ..self
        }
    }

    /// # Errors
    /// [`TopicObjectError::InvalidName`] for an empty name or one longer than
    /// `MAX_TOPIC_NAME_LEN` bytes.
    pub fn encode(&self) -> Result<Vec<u8>, TopicObjectError> {
        let mut bytes = Vec::with_capacity(
            FIXED_LEN + self.origin.len() + self.stream_name.len() + self.topic_name.len(),
        );
        let (state, deleted_at) = match self.state {
            TopicState::Live => (LIVE, 0),
            TopicState::Tombstone { deleted_at } => (TOMBSTONE, deleted_at),
        };
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.push(state);
        bytes.extend_from_slice(&self.cluster_uid.to_le_bytes());
        put_name(&mut bytes, "origin", &self.origin)?;
        bytes.extend_from_slice(&self.key.stream_id.to_le_bytes());
        put_name(&mut bytes, "stream name", &self.stream_name)?;
        bytes.extend_from_slice(&self.key.topic_id.to_le_bytes());
        put_name(&mut bytes, "topic name", &self.topic_name)?;
        bytes.extend_from_slice(&self.key.created_revision.to_le_bytes());
        bytes.extend_from_slice(&self.partition_count.to_le_bytes());
        bytes.push(self.compression.code());
        bytes.extend_from_slice(&self.max_message_size.to_le_bytes());
        bytes.extend_from_slice(&self.message_expiry.to_le_bytes());
        bytes.extend_from_slice(&self.max_topic_size.to_le_bytes());
        bytes.push(self.geo_mode.code());
        for timestamp in [self.created_at, self.published_at, deleted_at] {
            bytes.extend_from_slice(&timestamp.to_le_bytes());
        }
        bytes.extend_from_slice(&self.tombstone_grace.to_le_bytes());
        let mut read_cache_keys = 0;
        for (size, key) in [
            (self.read_cache_size, READ_CACHE_SIZE_KEY),
            (self.read_ahead, READ_AHEAD_KEY),
        ] {
            if size.is_some() {
                read_cache_keys |= key;
            }
        }
        bytes.push(read_cache_keys);
        for size in [self.read_cache_size, self.read_ahead] {
            bytes.extend_from_slice(&size.unwrap_or(0).to_le_bytes());
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    /// # Errors
    /// See [`TopicObjectError`]. An object that fails here must not be used
    /// in part.
    pub fn decode(bytes: &[u8]) -> Result<Self, TopicObjectError> {
        let mut reader = Reader::new(bytes);
        let magic = reader.u64()?;
        if magic != MAGIC {
            return Err(TopicObjectError::UnsupportedVersion(magic));
        }
        let state = reader.u8()?;
        let cluster_uid = reader.u128()?;
        let origin = reader.name()?;
        let stream_id = reader.u64()?;
        let stream_name = reader.name()?;
        let topic_id = reader.u64()?;
        let topic_name = reader.name()?;
        let created_revision = reader.u64()?;
        let partition_count = reader.u32()?;
        let compression = reader.u8()?;
        let max_message_size = reader.u64()?;
        let message_expiry = reader.u64()?;
        let max_topic_size = reader.u64()?;
        let geo_mode = reader.u8()?;
        let created_at = reader.u64()?;
        let published_at = reader.u64()?;
        let deleted_at = reader.u64()?;
        let tombstone_grace = reader.u64()?;
        let read_cache_keys = reader.u8()?;
        let read_cache_size = reader.u64()?;
        let read_ahead = reader.u64()?;
        let body_len = bytes.len() - reader.left();
        if reader.left() != CHECKSUM_LEN {
            return Err(TopicObjectError::WrongLength {
                len: bytes.len(),
                expected: body_len + CHECKSUM_LEN,
            });
        }
        let stored = reader.u32()?;
        let computed = crc32c::crc32c(&bytes[..body_len]);
        if stored != computed {
            return Err(TopicObjectError::ChecksumMismatch { stored, computed });
        }
        let state = match (state, deleted_at) {
            (LIVE, 0) => TopicState::Live,
            (TOMBSTONE, 1..) => TopicState::Tombstone { deleted_at },
            _ => return Err(TopicObjectError::InvalidField("state")),
        };
        if read_cache_keys & !(READ_CACHE_SIZE_KEY | READ_AHEAD_KEY) != 0 {
            return Err(TopicObjectError::InvalidField("read_cache_keys"));
        }
        Ok(Self {
            key: TopicKey {
                stream_id,
                topic_id,
                created_revision,
            },
            origin: utf8("origin", origin)?,
            cluster_uid,
            stream_name: utf8("stream name", stream_name)?,
            topic_name: utf8("topic name", topic_name)?,
            partition_count,
            compression: TopicCompression::from_code(compression)
                .ok_or(TopicObjectError::InvalidField("compression"))?,
            max_message_size,
            message_expiry,
            max_topic_size,
            geo_mode: TopicGeoMode::from_code(geo_mode)
                .ok_or(TopicObjectError::InvalidField("geo_mode"))?,
            created_at,
            published_at,
            state,
            tombstone_grace,
            read_cache_size: set_size(
                "read_cache_size",
                read_cache_keys & READ_CACHE_SIZE_KEY != 0,
                read_cache_size,
            )?,
            read_ahead: set_size(
                "read_ahead",
                read_cache_keys & READ_AHEAD_KEY != 0,
                read_ahead,
            )?,
        })
    }

    /// Read the object of the topic incarnation `key` under the root of
    /// `layout`.
    ///
    /// # Errors
    /// Any error of the read but [`ObjectStoreError::NotFound`], which is
    /// [`TopicRead::Missing`].
    pub async fn read<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
        key: &TopicKey,
    ) -> Result<TopicRead, ObjectStoreError> {
        let max_len = MAX_TOPIC_OBJECT_LEN as u64;
        match store.get_range(&layout.topic_key(key), 0..max_len).await {
            Ok(range) if range.size > max_len => {
                Ok(TopicRead::Invalid(TopicObjectError::WrongLength {
                    len: usize::try_from(range.size).unwrap_or(usize::MAX),
                    expected: MAX_TOPIC_OBJECT_LEN,
                }))
            }
            Ok(range) => Ok(match Self::decode(&range.bytes) {
                Ok(object) if object.key == *key => TopicRead::Found(object),
                Ok(object) => TopicRead::Invalid(TopicObjectError::KeyMismatch {
                    expected: *key,
                    found: object.key,
                }),
                Err(error) => TopicRead::Invalid(error),
            }),
            Err(ObjectStoreError::NotFound { .. }) => Ok(TopicRead::Missing),
            // An empty object has no readable range.
            Err(ObjectStoreError::InvalidRange { .. }) => {
                Ok(TopicRead::Invalid(TopicObjectError::Truncated(0)))
            }
            Err(error) => Err(error),
        }
    }

    /// Store this object under its key in the root of `layout`, over any
    /// object there.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidRequest`] for an object that
    /// [`Self::encode`] refuses, and any error of the put.
    pub async fn put<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
    ) -> Result<(), ObjectStoreError> {
        self.put_as(store, layout, PutMode::Overwrite, 0).await
    }

    /// Store this object under its key in the root of `layout`, recording
    /// `metadata_revision` in its user metadata, over any object there.
    ///
    /// # Errors
    /// [`ObjectStoreError::InvalidRequest`] for an object that
    /// [`Self::encode`] refuses, and any error of the put.
    pub async fn put_with_revision<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        metadata_revision: u64,
    ) -> Result<(), ObjectStoreError> {
        self.put_as(store, layout, PutMode::Overwrite, metadata_revision)
            .await
    }

    /// Read the [`TOPIC_METADATA_REVISION`] user metadata of the object under
    /// `key`. Returns `Ok(None)` when no object exists under `key`, and
    /// `Ok(Some(0))` when the object carries no revision header.
    ///
    /// # Errors
    /// Any error of [`ObjectStore::head`] other than [`ObjectStoreError::NotFound`].
    pub async fn read_metadata_revision<S: ObjectStore>(
        store: &S,
        layout: &KeyLayout,
        key: &TopicKey,
    ) -> Result<Option<u64>, ObjectStoreError> {
        match store.head(&layout.topic_key(key)).await {
            Ok(head) => Ok(Some(
                head.metadata
                    .get(TOPIC_METADATA_REVISION)
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0),
            )),
            Err(ObjectStoreError::NotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Store this object under its key in the root of `layout`, with the
    /// partition count of the object there when that one names the same
    /// incarnation and counts more. Returns the partition count it stored.
    ///
    /// A partition takes messages once the object counts it, so a count must
    /// never go back. The writer that is behind, as a deposed metadata
    /// primary whose put lands late, keeps the count that it did not know.
    /// Within one cluster, a put whose `metadata_revision` is lower than the
    /// revision stored in [`TOPIC_METADATA_REVISION`] is refused with
    /// [`ObjectStoreError::PreconditionFailed`].
    /// The put replaces only the object that it read, so a put that lands
    /// between the read and the write fails and a later pass reads again. A
    /// store that cannot replace on a condition fails the put, as an
    /// overwrite could take back a count that another writer stored.
    ///
    /// # Errors
    /// [`ObjectStoreError::PreconditionFailed`] when the same cluster stored a
    /// newer revision or another put replaced the object after the read.
    /// [`ObjectStoreError::InvalidRequest`] for an
    /// object that [`Self::encode`] refuses, and any error of the read or the
    /// put.
    pub async fn put_keeping_count<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        metadata_revision: u64,
    ) -> Result<u32, ObjectStoreError> {
        let key = layout.topic_key(&self.key);
        let mut filled_after_read = false;
        let (mode, stored) = loop {
            match store.get_range(&key, 0..MAX_TOPIC_OBJECT_LEN as u64).await {
                Ok(range) => {
                    let stored = Self::decode(&range.bytes)
                        .ok()
                        .filter(|stored| stored.key == self.key);
                    break (PutMode::IfMatch(range.etag), stored);
                }
                Err(ObjectStoreError::NotFound { .. }) => break (PutMode::IfAbsent, None),
                // An empty object has no readable range.
                Err(ObjectStoreError::InvalidRange { .. }) => {
                    let head = store.head(&key).await?;
                    if head.size == 0 {
                        break (PutMode::IfMatch(head.etag), None);
                    }
                    // A put filled the object after the read, and its etag
                    // is the head's, so the count it stored is read first.
                    // Emptied again, it fails as one more change after the
                    // read.
                    if filled_after_read {
                        return Err(ObjectStoreError::PreconditionFailed { key });
                    }
                    filled_after_read = true;
                }
                Err(error) => return Err(error),
            }
        };
        if let (PutMode::IfMatch(etag), Some(stored)) = (&mode, &stored)
            && stored.cluster_uid == self.cluster_uid
        {
            let head = match store.head(&key).await {
                Ok(head) => head,
                Err(ObjectStoreError::NotFound { .. }) => {
                    return Err(ObjectStoreError::PreconditionFailed { key });
                }
                Err(error) => return Err(error),
            };
            if head.etag != *etag {
                return Err(ObjectStoreError::PreconditionFailed { key });
            }
            let stored_revision = head
                .metadata
                .get(TOPIC_METADATA_REVISION)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            if stored_revision > metadata_revision {
                return Err(ObjectStoreError::PreconditionFailed { key });
            }
        }
        let stored_count = stored.map(|stored| stored.partition_count);
        let object = Self {
            partition_count: self.partition_count.max(stored_count.unwrap_or(0)),
            ..self.clone()
        };
        object
            .put_as(store, layout, mode, metadata_revision)
            .await?;
        Ok(object.partition_count)
    }

    async fn put_as<S: ObjectStore>(
        &self,
        store: &S,
        layout: &KeyLayout,
        mode: PutMode,
        metadata_revision: u64,
    ) -> Result<(), ObjectStoreError> {
        let body = self
            .encode()
            .map_err(|error| ObjectStoreError::InvalidRequest(error.to_string()))?;
        let mut options = PutOptions {
            mode,
            crc32c: Some(crc32c::crc32c(&body)),
            ..PutOptions::default()
        };
        if metadata_revision > 0 {
            let _: Option<String> = options.metadata.insert(
                TOPIC_METADATA_REVISION.to_owned(),
                metadata_revision.to_string(),
            );
        }
        store
            .put(
                &layout.topic_key(&self.key),
                PutBody::from_bytes(body),
                &options,
            )
            .await
            .map(drop)
    }
}

fn put_name(bytes: &mut Vec<u8>, field: &'static str, name: &str) -> Result<(), TopicObjectError> {
    let len = u8::try_from(name.len())
        .ok()
        .filter(|&len| len > 0)
        .ok_or(TopicObjectError::InvalidName(field))?;
    bytes.push(len);
    bytes.extend_from_slice(name.as_bytes());
    Ok(())
}

/// The size of a key whose bit is `set`. A size without its bit is zero.
const fn set_size(
    field: &'static str,
    set: bool,
    size: u64,
) -> Result<Option<u64>, TopicObjectError> {
    match (set, size) {
        (true, size) => Ok(Some(size)),
        (false, 0) => Ok(None),
        (false, _) => Err(TopicObjectError::InvalidField(field)),
    }
}

fn utf8(field: &'static str, bytes: &[u8]) -> Result<String, TopicObjectError> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| TopicObjectError::InvalidName(field))
}

/// Reads fields off the front of the bytes. A field past the end is
/// [`TopicObjectError::Truncated`].
struct Reader<'a> {
    left: &'a [u8],
    len: usize,
}

impl<'a> Reader<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self {
            left: bytes,
            len: bytes.len(),
        }
    }

    const fn left(&self) -> usize {
        self.left.len()
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], TopicObjectError> {
        let (field, rest) = self
            .left
            .split_at_checked(count)
            .ok_or(TopicObjectError::Truncated(self.len))?;
        self.left = rest;
        Ok(field)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], TopicObjectError> {
        self.take(N)?
            .try_into()
            .map_err(|_| TopicObjectError::Truncated(self.len))
    }

    fn u8(&mut self) -> Result<u8, TopicObjectError> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, TopicObjectError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, TopicObjectError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn u128(&mut self) -> Result<u128, TopicObjectError> {
        Ok(u128::from_le_bytes(self.array()?))
    }

    /// The bytes of a name, which [`utf8`] checks once the checksum holds.
    fn name(&mut self) -> Result<&'a [u8], TopicObjectError> {
        let len = usize::from(self.u8()?);
        self.take(len)
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use std::cell::RefCell;
    use std::ops::Range;

    use bytes::Bytes;
    use futures::executor::block_on;

    use super::*;
    use crate::memory::MemoryStore;
    use crate::store::{DeleteOutcome, ListPage, ListRequest, ObjectMeta, ObjectRange, PutOutcome};

    const KEY: TopicKey = TopicKey {
        stream_id: 1,
        topic_id: 22,
        created_revision: 4096,
    };

    fn layout() -> KeyLayout {
        KeyLayout::new("tenant/iggy").unwrap()
    }

    fn object() -> TopicObject {
        TopicObject {
            key: KEY,
            origin: "dc-a".to_owned(),
            cluster_uid: 0x0123_4567_89ab_cdef_0011_2233_4455_6677,
            stream_name: "orders".to_owned(),
            topic_name: "payments".to_owned(),
            partition_count: 12,
            compression: TopicCompression::Gzip,
            max_message_size: 10 * 1024 * 1024,
            message_expiry: 3_600_000_000,
            max_topic_size: u64::MAX,
            geo_mode: TopicGeoMode::Geo,
            created_at: 1_700_000_000_000_000,
            published_at: 1_700_000_000_500_000,
            state: TopicState::Live,
            tombstone_grace: 3_600_000_000,
            read_cache_size: Some(64 * 1024 * 1024),
            read_ahead: Some(0),
        }
    }

    #[test]
    fn given_fixed_len_when_counting_the_fields_should_match_the_layout() {
        // magic, state, cluster_uid, three name lengths, three ids, the
        // partition count, compression, three limits, geo_mode, three
        // timestamps, the tombstone grace, the read cache keys and their two
        // sizes, and the checksum.
        let fields = [
            8, 1, 16, 1, 1, 1, 8, 8, 8, 4, 1, 8, 8, 8, 1, 8, 8, 8, 8, 1, 8, 8, 4,
        ];
        assert_eq!(fields.iter().sum::<usize>(), FIXED_LEN);
        assert_eq!(MAX_TOPIC_OBJECT_LEN, 900);
    }

    #[test]
    fn given_live_and_tombstone_when_encoding_and_decoding_should_give_them_back() {
        let live = object();
        let tombstone = object().into_tombstone(1_700_000_900_000_000);
        let server_grace = TopicObject {
            tombstone_grace: 0,
            ..object()
        };

        for object in [live, tombstone, server_grace] {
            let encoded = object.encode().unwrap();
            assert_eq!(
                encoded.len(),
                FIXED_LEN
                    + object.origin.len()
                    + object.stream_name.len()
                    + object.topic_name.len()
            );
            assert_eq!(TopicObject::decode(&encoded), Ok(object));
        }
        assert!(object().is_live());
        assert!(!object().into_tombstone(1).is_live());
    }

    #[test]
    fn given_each_read_cache_a_topic_sets_when_encoding_and_decoding_should_give_it_back() {
        let sizes = [None, Some(0), Some(32 * 1024 * 1024)];
        for read_cache_size in sizes {
            for read_ahead in sizes {
                let object = TopicObject {
                    read_cache_size,
                    read_ahead,
                    ..object()
                };

                let encoded = object.encode().unwrap();

                assert_eq!(TopicObject::decode(&encoded), Ok(object));
            }
        }
    }

    #[test]
    fn given_names_of_the_longest_length_when_encoding_should_take_the_most_bytes() {
        let longest = "n".repeat(MAX_TOPIC_NAME_LEN);
        let object = TopicObject {
            origin: longest.clone(),
            stream_name: longest,
            topic_name: "é".repeat(MAX_TOPIC_NAME_LEN / 2) + "n",
            ..object()
        };

        let encoded = object.encode().unwrap();

        assert_eq!(encoded.len(), MAX_TOPIC_OBJECT_LEN);
        assert_eq!(TopicObject::decode(&encoded), Ok(object));
    }

    #[test]
    fn given_an_empty_or_too_long_name_when_encoding_should_refuse_it() {
        let too_long = "n".repeat(MAX_TOPIC_NAME_LEN + 1);
        for (object, field) in [
            (
                TopicObject {
                    origin: String::new(),
                    ..object()
                },
                "origin",
            ),
            (
                TopicObject {
                    stream_name: too_long.clone(),
                    ..object()
                },
                "stream name",
            ),
            (
                TopicObject {
                    topic_name: too_long,
                    ..object()
                },
                "topic name",
            ),
        ] {
            assert_eq!(object.encode(), Err(TopicObjectError::InvalidName(field)));
        }
    }

    #[test]
    fn given_any_flipped_bit_when_decoding_should_refuse_the_object() {
        let encoded = object().into_tombstone(7).encode().unwrap();

        for byte in 0..encoded.len() {
            for bit in 0..8 {
                let mut damaged = encoded.clone();
                damaged[byte] ^= 1 << bit;
                assert!(
                    TopicObject::decode(&damaged).is_err(),
                    "a flipped bit {bit} in byte {byte} went unnoticed"
                );
            }
        }
    }

    #[test]
    fn given_a_cut_or_extended_object_when_decoding_should_refuse_every_length() {
        let encoded = object().encode().unwrap();

        for len in 0..encoded.len() {
            assert!(
                TopicObject::decode(&encoded[..len]).is_err(),
                "an object cut to {len} bytes decoded"
            );
        }
        let mut extended = encoded.clone();
        extended.push(0);
        assert_eq!(
            TopicObject::decode(&extended),
            Err(TopicObjectError::WrongLength {
                len: encoded.len() + 1,
                expected: encoded.len(),
            })
        );
    }

    #[test]
    fn given_another_magic_when_decoding_should_report_an_unsupported_version() {
        for magic in [*b"IGGYTOP1", *b"IGGYTOP2"] {
            let mut encoded = object().encode().unwrap();
            encoded[..8].copy_from_slice(&magic);

            assert_eq!(
                TopicObject::decode(&encoded),
                Err(TopicObjectError::UnsupportedVersion(u64::from_le_bytes(
                    magic
                )))
            );
        }
    }

    /// The encoding of `object` with the byte at `offset` set to `value` and
    /// the checksum fixed, so only the field check can refuse it.
    fn with_byte(object: &TopicObject, offset: usize, value: u8) -> Vec<u8> {
        let mut encoded = object.encode().unwrap();
        encoded[offset] = value;
        let body_len = encoded.len() - CHECKSUM_LEN;
        let checksum = crc32c::crc32c(&encoded[..body_len]);
        encoded[body_len..].copy_from_slice(&checksum.to_le_bytes());
        encoded
    }

    #[test]
    fn given_unknown_codes_with_a_valid_checksum_when_decoding_should_name_the_field() {
        let object = object();
        let names = object.origin.len() + object.stream_name.len() + object.topic_name.len();
        // Offsets past the three names: the state, compression and geo_mode.
        let compression = 8 + 1 + 16 + 3 + 3 * 8 + 4 + names;
        let geo_mode = compression + 1 + 3 * 8;
        for (offset, field) in [
            (8, "state"),
            (compression, "compression"),
            (geo_mode, "geo_mode"),
        ] {
            assert_eq!(
                TopicObject::decode(&with_byte(&object, offset, 9)),
                Err(TopicObjectError::InvalidField(field)),
                "{field}"
            );
        }
        // A live object with a deletion time, and a tombstone without one.
        assert_eq!(
            TopicObject::decode(&with_byte(&object, 8, TOMBSTONE)),
            Err(TopicObjectError::InvalidField("state"))
        );
        assert_eq!(
            TopicObject::decode(&with_byte(&object.into_tombstone(1), 8, LIVE)),
            Err(TopicObjectError::InvalidField("state"))
        );
    }

    #[test]
    fn given_an_unknown_read_cache_key_or_a_size_without_its_key_when_decoding_should_refuse_it() {
        let unset = TopicObject {
            read_cache_size: None,
            read_ahead: None,
            ..object()
        };
        let keys = unset.encode().unwrap().len() - CHECKSUM_LEN - 2 * 8 - 1;
        let read_cache_size = keys + 1;
        let read_ahead = read_cache_size + 8;

        for (offset, value, field) in [
            (keys, READ_CACHE_SIZE_KEY | 4, "read_cache_keys"),
            (keys, 1 << 7, "read_cache_keys"),
            (read_cache_size, 1, "read_cache_size"),
            (read_ahead + 7, 1, "read_ahead"),
        ] {
            assert_eq!(
                TopicObject::decode(&with_byte(&unset, offset, value)),
                Err(TopicObjectError::InvalidField(field)),
                "byte {offset} set to {value}"
            );
        }
        assert_eq!(
            TopicObject::decode(&with_byte(&unset, keys, READ_AHEAD_KEY)),
            Ok(TopicObject {
                read_ahead: Some(0),
                ..unset
            }),
            "a key's bit alone sets it to zero"
        );
    }

    #[test]
    fn given_a_name_that_is_not_utf8_when_decoding_should_refuse_it() {
        let object = object();
        // The first byte of the origin.
        let encoded = with_byte(&object, 8 + 1 + 16 + 1, 0xff);

        assert_eq!(
            TopicObject::decode(&encoded),
            Err(TopicObjectError::InvalidName("origin"))
        );
    }

    #[test]
    fn given_codes_when_round_tripped_should_keep_the_binary_protocol_values() {
        for compression in [TopicCompression::None, TopicCompression::Gzip] {
            assert_eq!(
                TopicCompression::from_code(compression.code()),
                Some(compression)
            );
        }
        assert_eq!(TopicCompression::None.code(), 1);
        assert_eq!(TopicCompression::Gzip.code(), 2);
        for (mode, code) in [
            (TopicGeoMode::Geo, 1),
            (TopicGeoMode::GeoTiered, 2),
            (TopicGeoMode::GeoLink, 3),
        ] {
            assert_eq!(mode.code(), code);
            assert_eq!(TopicGeoMode::from_code(code), Some(mode));
        }
        for code in [0, 3, u8::MAX] {
            assert_eq!(TopicCompression::from_code(code), None);
        }
        for code in [0, 4, u8::MAX] {
            assert_eq!(TopicGeoMode::from_code(code), None);
        }
    }

    fn put_raw(store: &MemoryStore, key: &TopicKey, bytes: Vec<u8>) {
        block_on(store.put(
            &layout().topic_key(key),
            PutBody::from_bytes(Bytes::from(bytes)),
            &PutOptions::default(),
        ))
        .unwrap();
    }

    #[test]
    fn given_a_stored_object_when_reading_its_key_should_find_it() {
        let store = MemoryStore::new();
        let layout = layout();
        let tombstone = object().into_tombstone(9);

        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Missing
        );
        block_on(object().put(&store, &layout)).unwrap();
        assert_eq!(store.keys(), [layout.topic_key(&KEY)]);
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Found(object())
        );
        block_on(tombstone.put(&store, &layout)).unwrap();
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Found(tombstone)
        );
    }

    #[test]
    fn given_bytes_that_are_not_the_object_of_the_key_when_reading_should_report_them_invalid() {
        let store = MemoryStore::new();
        let layout = layout();
        let other = TopicKey {
            created_revision: 1,
            ..KEY
        };

        put_raw(&store, &KEY, b"not a topic object".to_vec());
        assert!(matches!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Invalid(_)
        ));
        put_raw(&store, &KEY, Vec::new());
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Invalid(TopicObjectError::Truncated(0))
        );
        put_raw(&store, &KEY, vec![0; MAX_TOPIC_OBJECT_LEN + 1]);
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Invalid(TopicObjectError::WrongLength {
                len: MAX_TOPIC_OBJECT_LEN + 1,
                expected: MAX_TOPIC_OBJECT_LEN,
            })
        );
        put_raw(&store, &other, object().encode().unwrap());
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &other)).unwrap(),
            TopicRead::Invalid(TopicObjectError::KeyMismatch {
                expected: other,
                found: KEY,
            })
        );
    }

    #[test]
    fn given_an_object_that_does_not_encode_when_putting_should_store_nothing() {
        let store = MemoryStore::new();
        let object = TopicObject {
            topic_name: String::new(),
            ..object()
        };

        let result = block_on(object.put(&store, &layout()));

        assert!(matches!(result, Err(ObjectStoreError::InvalidRequest(_))));
        assert!(store.is_empty());
    }

    fn counting(partition_count: u32) -> TopicObject {
        TopicObject {
            partition_count,
            ..object()
        }
    }

    #[test]
    fn given_a_stored_object_that_counts_more_partitions_when_putting_late_should_keep_its_count() {
        let store = MemoryStore::new();
        let layout = layout();
        let read = || block_on(TopicObject::read(&store, &layout, &KEY)).unwrap();

        assert_eq!(
            block_on(counting(3).put_keeping_count(&store, &layout, 0)).unwrap(),
            3
        );
        assert_eq!(
            block_on(
                TopicObject {
                    stream_name: "renamed".to_owned(),
                    ..counting(2)
                }
                .put_keeping_count(&store, &layout, 0)
            )
            .unwrap(),
            3,
            "a writer that is behind keeps the count it did not know"
        );
        assert_eq!(
            read(),
            TopicRead::Found(TopicObject {
                stream_name: "renamed".to_owned(),
                ..counting(3)
            })
        );
        block_on(
            counting(2)
                .into_tombstone(9)
                .put_keeping_count(&store, &layout, 0),
        )
        .unwrap();
        assert_eq!(read(), TopicRead::Found(counting(3).into_tombstone(9)));
        assert_eq!(
            block_on(counting(4).put_keeping_count(&store, &layout, 0)).unwrap(),
            4
        );
        assert_eq!(read(), TopicRead::Found(counting(4)));
    }

    #[test]
    fn given_a_stored_object_with_a_newer_metadata_revision_when_putting_stale_should_refuse() {
        let store = MemoryStore::new();
        let layout = layout();
        let newer = TopicObject {
            geo_mode: TopicGeoMode::GeoTiered,
            read_cache_size: Some(16 * 1024 * 1024),
            ..object()
        };
        let stale = TopicObject {
            geo_mode: TopicGeoMode::Geo,
            read_cache_size: None,
            ..object()
        };

        assert_eq!(
            block_on(newer.put_keeping_count(&store, &layout, 10)).unwrap(),
            newer.partition_count
        );
        assert_eq!(
            block_on(TopicObject::read_metadata_revision(&store, &layout, &KEY)).unwrap(),
            Some(10)
        );
        assert!(matches!(
            block_on(stale.put_keeping_count(&store, &layout, 5)),
            Err(ObjectStoreError::PreconditionFailed { .. })
        ));
        assert_eq!(
            block_on(TopicObject::read(&store, &layout, &KEY)).unwrap(),
            TopicRead::Found(newer.clone())
        );

        let tombstone_stale = newer.into_tombstone(99);
        assert!(matches!(
            block_on(tombstone_stale.put_keeping_count(&store, &layout, 5)),
            Err(ObjectStoreError::PreconditionFailed { .. })
        ));
        let encoded = object().encode().unwrap();
        assert_eq!(&encoded[..8], b"IGGYTOP3");
    }

    #[test]
    fn given_an_object_of_another_incarnation_or_none_when_putting_should_store_its_own_count() {
        let store = MemoryStore::new();
        let layout = layout();
        put_raw(&store, &KEY, Vec::new());

        assert_eq!(
            block_on(counting(2).put_keeping_count(&store, &layout, 0)).unwrap(),
            2
        );
        let foreign = TopicObject {
            key: TopicKey {
                created_revision: 1,
                ..KEY
            },
            ..counting(9)
        };
        put_raw(&store, &KEY, foreign.encode().unwrap());

        assert_eq!(
            block_on(counting(2).put_keeping_count(&store, &layout, 0)).unwrap(),
            2
        );
    }

    /// A store that takes puts of no condition and refuses the others.
    struct Unconditional(MemoryStore);

    impl ObjectStore for Unconditional {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            if options.mode != PutMode::Overwrite {
                return Err(ObjectStoreError::Unsupported("a condition".to_owned()));
            }
            self.0.put(key, body, options).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            self.0.get_range(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.0.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.0.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.0.list(request).await
        }
    }

    #[test]
    fn given_a_store_without_conditional_puts_when_putting_should_fail_and_keep_the_object() {
        let store = Unconditional(MemoryStore::new());
        let layout = layout();
        put_raw(&store.0, &KEY, counting(3).encode().unwrap());

        let result = block_on(counting(2).put_keeping_count(&store, &layout, 0));

        assert!(
            matches!(result, Err(ObjectStoreError::Unsupported(_))),
            "{result:?}"
        );
        assert_eq!(
            block_on(TopicObject::read(&store.0, &layout, &KEY)).unwrap(),
            TopicRead::Found(counting(3))
        );
    }

    /// A store whose object another writer empties for each range read and
    /// fills again, with the last of `fills`, before the read returns.
    struct FilledAfterRead {
        store: MemoryStore,
        fills: RefCell<Vec<Vec<u8>>>,
    }

    impl ObjectStore for FilledAfterRead {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            self.store.put(key, body, options).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            let Some(filled) = self.fills.borrow_mut().pop() else {
                return self.store.get_range(key, range).await;
            };
            let options = PutOptions::default();
            self.store
                .put(key, PutBody::from_bytes(Bytes::new()), &options)
                .await?;
            let empty = self.store.get_range(key, range).await;
            self.store
                .put(key, PutBody::from_bytes(Bytes::from(filled)), &options)
                .await?;
            empty
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.store.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.store.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.store.list(request).await
        }
    }

    #[test]
    fn given_an_empty_object_filled_after_the_read_when_putting_should_keep_the_count_it_holds() {
        let layout = layout();
        let store = FilledAfterRead {
            store: MemoryStore::new(),
            fills: RefCell::new(vec![counting(5).encode().unwrap()]),
        };

        assert_eq!(
            block_on(counting(2).put_keeping_count(&store, &layout, 0)).unwrap(),
            5
        );
        assert_eq!(
            block_on(TopicObject::read(&store.store, &layout, &KEY)).unwrap(),
            TopicRead::Found(counting(5))
        );

        let store = FilledAfterRead {
            fills: RefCell::new(vec![
                counting(6).encode().unwrap(),
                counting(5).encode().unwrap(),
            ]),
            ..store
        };
        let result = block_on(counting(2).put_keeping_count(&store, &layout, 0));
        assert!(
            matches!(result, Err(ObjectStoreError::PreconditionFailed { .. })),
            "emptied again after the second read: {result:?}"
        );
        assert_eq!(
            block_on(TopicObject::read(&store.store, &layout, &KEY)).unwrap(),
            TopicRead::Found(counting(6))
        );
    }
}
