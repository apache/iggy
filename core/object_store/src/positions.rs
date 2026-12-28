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

//! The positions of the consumers of one log, as one node of the cluster
//! that reads the log holds them: what carries consumer positions between
//! datacenters.
//!
//! A log is the messages of a geo topic as its origin wrote them, named by
//! [`GeoLog`]. Each node of each cluster that holds a topic of the log, the
//! geo topic itself or a shadow topic of it, writes one object for it into
//! its own store under [`crate::KeyLayout::positions_key`]. Every other cluster
//! reads those objects and takes, for each holder and partition, the highest
//! [`GeoPosition`]. A holder is a consumer group, the external offsets of a
//! consumer group, or a plain consumer, see [`PositionHolder`].
//!
//! All integers are little-endian. A name is its length in one byte and as
//! many bytes of UTF-8, and it is never empty:
//!
//! ```text
//! magic u64 | origin | stream_id u64 | topic_id u64 | created_revision u64
//! replica u8 | published_at u64 | partition_count u32
//! per partition, ids ascending:
//!   partition_id u32 | entry_count u32
//!   per entry, holders ascending:
//!     holder u8 | group name, or consumer_id u32 for a plain consumer
//!     reset u64 | kind u8 | offset u64
//! [IGGYPOS3 only] forgotten_partition_count u32
//! [IGGYPOS3 only] per forgotten partition, ids ascending (nonempty only):
//!   partition_id u32 | entry_count u32
//!   per entry, holders ascending (kind 0 Deleted or 1 Unset, offset 0):
//!     holder u8 | group name, or consumer_id u32 for a plain consumer
//!     reset u64 | kind u8 | offset u64
//! crc32c of every byte before it u32
//! ```
//!
//! The holder byte is 0 for a consumer group, 1 for the external offsets of
//! a consumer group and 2 for a plain consumer. The magic names the version:
//! `IGGYPOS2` omits the forgotten map when none exist, and `IGGYPOS3` appends
//! the forgotten partition count and map before the checksum. A reader refuses
//! a magic it does not know.

use std::collections::BTreeMap;

const MAGIC_V2: u64 = u64::from_le_bytes(*b"IGGYPOS2");
const MAGIC_V3: u64 = u64::from_le_bytes(*b"IGGYPOS3");
const CHECKSUM_LEN: usize = size_of::<u32>();

/// The longest group name, in bytes: the most that its one-byte length says.
pub const MAX_GROUP_NAME_LEN: usize = u8::MAX as usize;

/// The most holders of one kind that one partition holds positions for.
pub const POSITIONS_PER_KIND_MAX: usize = 4_096;

/// The most holders one partition of one object names: those of the three
/// kinds of [`PositionHolder`].
pub const POSITIONS_PER_PARTITION_MAX: usize = 3 * POSITIONS_PER_KIND_MAX;

/// The most recently forgotten holders of one kind that one partition publishes
/// to confirm drops across datacenters.
pub const FORGOTTEN_PER_KIND_MAX: usize = 512;

/// The most recently forgotten holders one partition of one object names across
/// the three kinds of [`PositionHolder`].
pub const FORGOTTEN_PER_PARTITION_MAX: usize = 3 * FORGOTTEN_PER_KIND_MAX;

/// The most bytes a positions object takes.
pub const MAX_POSITIONS_OBJECT_LEN: usize = 16 * 1024 * 1024;

const KIND_DELETED: u8 = 0;
const KIND_UNSET: u8 = 1;
const KIND_OFFSET: u8 = 2;
const HOLDER_GROUP: u8 = 0;
const HOLDER_EXTERNAL_GROUP: u8 = 1;
const HOLDER_CONSUMER: u8 = 2;

/// One log, as its origin names it. The ids and the revision are the
/// origin's, which a shadow topic keeps, so every cluster names a log the
/// same way.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GeoLog {
    /// The `geo.origin` of the cluster that writes the log.
    pub origin: String,
    /// The origin's id of the topic's stream.
    pub stream_id: u64,
    /// The origin's id of the topic.
    pub topic_id: u64,
    /// The revision at which the origin created the topic's partitions.
    pub created_revision: u64,
}

/// Where one node keeps its positions of one log.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PositionsKey {
    /// The log whose positions the object holds.
    pub log: GeoLog,
    /// The replica id of the node that wrote the object.
    pub replica: u8,
}

/// Who holds a position on a log, as every cluster that reads the log names
/// it.
///
/// Group ids belong to one cluster, so a group goes by its name. A plain
/// consumer's id is the one its client chose, or the hash of its name, the
/// same in every cluster.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PositionHolder {
    /// The offsets that a consumer group stores as itself.
    Group(String),
    /// The external offsets of a consumer group: those of a group that
    /// another system manages, as the Kafka gateway keeps a Kafka group's.
    ExternalGroup(String),
    /// A plain consumer.
    Consumer(u32),
}

impl PositionHolder {
    /// The group name of a group's holder, `None` for a plain consumer.
    #[must_use]
    pub fn group_name(&self) -> Option<&str> {
        match self {
            Self::Group(name) | Self::ExternalGroup(name) => Some(name),
            Self::Consumer(_) => None,
        }
    }
}

/// What a holder's position on a partition is. The order is the merge order
/// within one reset: a tombstone is below a deleted offset, which is below
/// any offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PositionValue {
    /// The group was deleted.
    Deleted,
    /// The group's offset was deleted, so the group starts over.
    Unset,
    /// The last offset the group consumed.
    Offset(u64),
}

/// A holder's position on one partition.
///
/// Of two positions the one with the higher reset wins, and within one reset
/// the higher value. A reset counts the times that a cluster moved the group
/// back, so a seek backwards wins over a higher offset that another cluster
/// had before the seek.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GeoPosition {
    /// How many times a cluster moved the holder back on the partition.
    pub reset: u64,
    /// The position within that reset.
    pub value: PositionValue,
}

/// The positions of the holders of one log on one node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionsObject {
    /// The log and the node whose positions the object holds, which also
    /// name the object's key.
    pub key: PositionsKey,
    /// When the node built the object, in microseconds since the Unix epoch.
    pub published_at: u64,
    /// By partition id, then by holder.
    pub partitions: BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>,
    /// Recently forgotten ended holders by partition id, published so peers
    /// still holding the same dead entry can confirm and drop it.
    pub forgotten: BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>,
}

/// Why the bytes of a positions object are not a [`PositionsObject`] that
/// this build reads, or why a [`PositionsObject`] cannot be written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PositionsObjectError {
    /// The object ends before its fields do. It holds the object's length.
    #[error("the positions object is {0} bytes, too short for its fields")]
    Truncated(usize),
    /// The magic names a version that this build does not read. It holds the
    /// magic.
    #[error("the positions object starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    /// The object's length is not the length of its fields and checksum.
    #[error("the positions object is {len} bytes, and its fields take {expected}")]
    WrongLength {
        /// The bytes of the object.
        len: usize,
        /// The bytes that its fields and checksum take.
        expected: usize,
    },
    /// The object takes more than [`MAX_POSITIONS_OBJECT_LEN`] bytes. It
    /// holds the bytes counted when the limit was passed, or `usize::MAX` for
    /// more partitions than a `u32` counts.
    #[error("the positions object is {0} bytes, more than {MAX_POSITIONS_OBJECT_LEN}")]
    TooLarge(usize),
    /// The object's bytes do not hash to the checksum at its end.
    #[error(
        "the positions object's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}"
    )]
    ChecksumMismatch {
        /// The checksum that the object carries.
        stored: u32,
        /// The CRC32C of the bytes before it.
        computed: u32,
    },
    /// A name that is empty, longer than 255 bytes or not UTF-8. It holds the
    /// name of the field.
    #[error("the positions object's {0} is empty, longer than 255 bytes or not UTF-8")]
    InvalidName(&'static str),
    /// A field whose value this build does not know, such as the kind of a
    /// position or of a holder. It holds the name of the field.
    #[error("the positions object's {0} holds a value that this build does not know")]
    InvalidField(&'static str),
    /// Partitions or holders that do not ascend strictly. It holds what is
    /// out of order.
    #[error("the positions object lists {0} out of order or twice")]
    Unordered(&'static str),
    /// A partition with more than [`POSITIONS_PER_PARTITION_MAX`] holders.
    /// It holds their number.
    #[error("a partition of the positions object names {0} holders, more than the most one holds")]
    TooManyHolders(usize),
    /// The object describes another log or node than its key names.
    #[error("the positions object under the key of {expected:?} describes {found:?}")]
    KeyMismatch {
        /// The key that the object was read under.
        expected: Box<PositionsKey>,
        /// The key that the object describes.
        found: Box<PositionsKey>,
    },
}

impl PositionValue {
    const fn code(self) -> (u8, u64) {
        match self {
            Self::Deleted => (KIND_DELETED, 0),
            Self::Unset => (KIND_UNSET, 0),
            Self::Offset(offset) => (KIND_OFFSET, offset),
        }
    }

    const fn from_code(kind: u8, offset: u64) -> Option<Self> {
        match (kind, offset) {
            (KIND_DELETED, 0) => Some(Self::Deleted),
            (KIND_UNSET, 0) => Some(Self::Unset),
            (KIND_OFFSET, offset) => Some(Self::Offset(offset)),
            _ => None,
        }
    }

    /// The value of a holder whose stored offset is `offset`.
    #[must_use]
    pub const fn of_offset(offset: Option<u64>) -> Self {
        match offset {
            Some(offset) => Self::Offset(offset),
            None => Self::Unset,
        }
    }
}

impl PositionsObject {
    /// # Errors
    /// [`PositionsObjectError::InvalidName`] for an empty origin or group
    /// name or one longer than 255 bytes,
    /// [`PositionsObjectError::TooManyHolders`] for a partition with more
    /// than [`POSITIONS_PER_PARTITION_MAX`] holders, and
    /// [`PositionsObjectError::TooLarge`] past
    /// [`MAX_POSITIONS_OBJECT_LEN`].
    pub fn encode(&self) -> Result<Vec<u8>, PositionsObjectError> {
        let has_forgotten = self.forgotten.values().any(|holders| !holders.is_empty());
        let magic = if has_forgotten { MAGIC_V3 } else { MAGIC_V2 };
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&magic.to_le_bytes());
        put_name(&mut bytes, "origin", &self.key.log.origin)?;
        for id in [
            self.key.log.stream_id,
            self.key.log.topic_id,
            self.key.log.created_revision,
        ] {
            bytes.extend_from_slice(&id.to_le_bytes());
        }
        bytes.push(self.key.replica);
        bytes.extend_from_slice(&self.published_at.to_le_bytes());
        encode_partition_map(
            &mut bytes,
            &self.partitions,
            POSITIONS_PER_PARTITION_MAX,
            false,
        )?;
        if has_forgotten {
            encode_partition_map(
                &mut bytes,
                &self.forgotten,
                FORGOTTEN_PER_PARTITION_MAX,
                true,
            )?;
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    /// # Errors
    /// See [`PositionsObjectError`]. An object that fails here must not be
    /// used in part.
    pub fn decode(bytes: &[u8]) -> Result<Self, PositionsObjectError> {
        if bytes.len() > MAX_POSITIONS_OBJECT_LEN {
            return Err(PositionsObjectError::TooLarge(bytes.len()));
        }
        let body_len = bytes
            .len()
            .checked_sub(CHECKSUM_LEN)
            .ok_or(PositionsObjectError::Truncated(bytes.len()))?;
        let mut reader = Reader::new(&bytes[..body_len]);
        let magic = reader.u64()?;
        if magic != MAGIC_V2 && magic != MAGIC_V3 {
            return Err(PositionsObjectError::UnsupportedVersion(magic));
        }
        let stored = u32::from_le_bytes(
            bytes[body_len..]
                .try_into()
                .map_err(|_| PositionsObjectError::Truncated(bytes.len()))?,
        );
        let computed = crc32c::crc32c(&bytes[..body_len]);
        if stored != computed {
            return Err(PositionsObjectError::ChecksumMismatch { stored, computed });
        }
        let origin = utf8("origin", reader.name()?)?;
        let stream_id = reader.u64()?;
        let topic_id = reader.u64()?;
        let created_revision = reader.u64()?;
        let replica = reader.u8()?;
        let published_at = reader.u64()?;
        let partitions = decode_partition_map(&mut reader, POSITIONS_PER_PARTITION_MAX, false)?;
        let forgotten = if magic == MAGIC_V3 {
            decode_partition_map(&mut reader, FORGOTTEN_PER_PARTITION_MAX, true)?
        } else {
            BTreeMap::new()
        };
        if reader.left() != 0 {
            return Err(PositionsObjectError::WrongLength {
                len: bytes.len(),
                expected: bytes.len() - reader.left(),
            });
        }
        Ok(Self {
            key: PositionsKey {
                log: GeoLog {
                    origin,
                    stream_id,
                    topic_id,
                    created_revision,
                },
                replica,
            },
            published_at,
            partitions,
            forgotten,
        })
    }

    /// The object that `bytes`, read under the key of `expected`, holds.
    ///
    /// # Errors
    /// See [`PositionsObjectError`], and
    /// [`PositionsObjectError::KeyMismatch`] for an object that describes
    /// another log or node than its key.
    pub fn decode_under(
        expected: &PositionsKey,
        bytes: &[u8],
    ) -> Result<Self, PositionsObjectError> {
        let object = Self::decode(bytes)?;
        if object.key != *expected {
            return Err(PositionsObjectError::KeyMismatch {
                expected: Box::new(expected.clone()),
                found: Box::new(object.key),
            });
        }
        Ok(object)
    }
}

fn encode_partition_map(
    bytes: &mut Vec<u8>,
    map: &BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>,
    max_per_partition: usize,
    ended_only: bool,
) -> Result<(), PositionsObjectError> {
    let partition_count = if ended_only {
        map.values().filter(|holders| !holders.is_empty()).count()
    } else {
        map.len()
    };
    let partitions =
        u32::try_from(partition_count).map_err(|_| PositionsObjectError::TooLarge(usize::MAX))?;
    bytes.extend_from_slice(&partitions.to_le_bytes());
    for (partition_id, holders) in map {
        if ended_only && holders.is_empty() {
            continue;
        }
        if holders.len() > max_per_partition {
            return Err(PositionsObjectError::TooManyHolders(holders.len()));
        }
        bytes.extend_from_slice(&partition_id.to_le_bytes());
        let count = u32::try_from(holders.len())
            .map_err(|_| PositionsObjectError::TooManyHolders(holders.len()))?;
        bytes.extend_from_slice(&count.to_le_bytes());
        for (holder, position) in holders {
            if ended_only && matches!(position.value, PositionValue::Offset(_)) {
                return Err(PositionsObjectError::InvalidField("kind"));
            }
            put_holder(bytes, holder)?;
            let (kind, offset) = position.value.code();
            bytes.extend_from_slice(&position.reset.to_le_bytes());
            bytes.push(kind);
            bytes.extend_from_slice(&offset.to_le_bytes());
        }
        if bytes.len() + CHECKSUM_LEN > MAX_POSITIONS_OBJECT_LEN {
            return Err(PositionsObjectError::TooLarge(bytes.len() + CHECKSUM_LEN));
        }
    }
    Ok(())
}

fn decode_partition_map(
    reader: &mut Reader<'_>,
    max_per_partition: usize,
    ended_only: bool,
) -> Result<BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>, PositionsObjectError> {
    let partition_count = reader.u32()?;
    let mut partitions = BTreeMap::new();
    let mut last_partition = None;
    for _ in 0..partition_count {
        let partition_id = reader.u32()?;
        if last_partition.is_some_and(|last| last >= partition_id) {
            return Err(PositionsObjectError::Unordered("partitions"));
        }
        last_partition = Some(partition_id);
        let count = reader.u32()? as usize;
        if count > max_per_partition {
            return Err(PositionsObjectError::TooManyHolders(count));
        }
        let mut holders = BTreeMap::new();
        for _ in 0..count {
            let holder = reader.holder()?;
            if holders
                .last_key_value()
                .is_some_and(|(last, _)| *last >= holder)
            {
                return Err(PositionsObjectError::Unordered("holders"));
            }
            let reset = reader.u64()?;
            let kind = reader.u8()?;
            let offset = reader.u64()?;
            let value = PositionValue::from_code(kind, offset)
                .ok_or(PositionsObjectError::InvalidField("kind"))?;
            if ended_only && matches!(value, PositionValue::Offset(_)) {
                return Err(PositionsObjectError::InvalidField("kind"));
            }
            let _: Option<GeoPosition> = holders.insert(holder, GeoPosition { reset, value });
        }
        let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
            partitions.insert(partition_id, holders);
    }
    Ok(partitions)
}

fn put_holder(bytes: &mut Vec<u8>, holder: &PositionHolder) -> Result<(), PositionsObjectError> {
    match holder {
        PositionHolder::Group(name) => {
            bytes.push(HOLDER_GROUP);
            put_name(bytes, "group name", name)
        }
        PositionHolder::ExternalGroup(name) => {
            bytes.push(HOLDER_EXTERNAL_GROUP);
            put_name(bytes, "group name", name)
        }
        PositionHolder::Consumer(consumer_id) => {
            bytes.push(HOLDER_CONSUMER);
            bytes.extend_from_slice(&consumer_id.to_le_bytes());
            Ok(())
        }
    }
}

fn put_name(
    bytes: &mut Vec<u8>,
    field: &'static str,
    name: &str,
) -> Result<(), PositionsObjectError> {
    let len = u8::try_from(name.len())
        .ok()
        .filter(|&len| len > 0)
        .ok_or(PositionsObjectError::InvalidName(field))?;
    bytes.push(len);
    bytes.extend_from_slice(name.as_bytes());
    Ok(())
}

fn utf8(field: &'static str, bytes: &[u8]) -> Result<String, PositionsObjectError> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| PositionsObjectError::InvalidName(field))
}

/// Reads fields off the front of the bytes. A field past the end is
/// [`PositionsObjectError::Truncated`].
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

    fn take(&mut self, count: usize) -> Result<&'a [u8], PositionsObjectError> {
        let (taken, left) = self
            .left
            .split_at_checked(count)
            .ok_or(PositionsObjectError::Truncated(self.len))?;
        self.left = left;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], PositionsObjectError> {
        self.take(N)?
            .try_into()
            .map_err(|_| PositionsObjectError::Truncated(self.len))
    }

    fn u8(&mut self) -> Result<u8, PositionsObjectError> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, PositionsObjectError> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, PositionsObjectError> {
        self.array().map(u64::from_le_bytes)
    }

    fn name(&mut self) -> Result<&'a [u8], PositionsObjectError> {
        let len = self.u8()?;
        if len == 0 {
            return Err(PositionsObjectError::InvalidName("name"));
        }
        self.take(usize::from(len))
    }

    fn holder(&mut self) -> Result<PositionHolder, PositionsObjectError> {
        match self.u8()? {
            HOLDER_GROUP => Ok(PositionHolder::Group(utf8("group name", self.name()?)?)),
            HOLDER_EXTERNAL_GROUP => Ok(PositionHolder::ExternalGroup(utf8(
                "group name",
                self.name()?,
            )?)),
            HOLDER_CONSUMER => self.u32().map(PositionHolder::Consumer),
            _ => Err(PositionsObjectError::InvalidField("holder")),
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    fn group(name: &str) -> PositionHolder {
        PositionHolder::Group(name.to_owned())
    }

    fn object() -> PositionsObject {
        PositionsObject {
            key: PositionsKey {
                log: GeoLog {
                    origin: "dc-a".to_owned(),
                    stream_id: 3,
                    topic_id: 7,
                    created_revision: 41,
                },
                replica: 2,
            },
            published_at: 1_700_000_000_000_000,
            partitions: BTreeMap::from([
                (
                    0,
                    BTreeMap::from([
                        (
                            group("billing"),
                            GeoPosition {
                                reset: 1,
                                value: PositionValue::Offset(99),
                            },
                        ),
                        (
                            group("gone"),
                            GeoPosition {
                                reset: 4,
                                value: PositionValue::Deleted,
                            },
                        ),
                        (
                            group("restart"),
                            GeoPosition {
                                reset: 2,
                                value: PositionValue::Unset,
                            },
                        ),
                        (
                            PositionHolder::ExternalGroup("kafka.cg.billing".to_owned()),
                            GeoPosition {
                                reset: 0,
                                value: PositionValue::Offset(120),
                            },
                        ),
                        (
                            PositionHolder::Consumer(7),
                            GeoPosition {
                                reset: 3,
                                value: PositionValue::Offset(15),
                            },
                        ),
                    ]),
                ),
                (5, BTreeMap::new()),
            ]),
            forgotten: BTreeMap::new(),
        }
    }

    #[test]
    fn given_forgotten_entries_when_round_tripping_should_encode_v3_and_reject_live_offsets() {
        let mut object = object();
        object.forgotten.insert(
            0,
            BTreeMap::from([
                (
                    group("old-gone"),
                    GeoPosition {
                        reset: 2,
                        value: PositionValue::Deleted,
                    },
                ),
                (
                    PositionHolder::Consumer(9),
                    GeoPosition {
                        reset: 1,
                        value: PositionValue::Unset,
                    },
                ),
            ]),
        );
        let bytes = object.encode().unwrap();
        assert_eq!(&bytes[..8], b"IGGYPOS3");
        assert_eq!(PositionsObject::decode(&bytes).unwrap(), object);

        let mut invalid = object;
        invalid.forgotten.get_mut(&0).unwrap().insert(
            PositionHolder::Consumer(10),
            GeoPosition {
                reset: 1,
                value: PositionValue::Offset(5),
            },
        );
        assert_eq!(
            invalid.encode(),
            Err(PositionsObjectError::InvalidField("kind"))
        );
    }

    #[test]
    fn given_positions_when_round_tripping_should_keep_every_entry() {
        let object = object();
        let bytes = object.encode().unwrap();

        assert_eq!(PositionsObject::decode(&bytes).unwrap(), object);
        assert_eq!(
            PositionsObject::decode_under(&object.key, &bytes).unwrap(),
            object
        );
    }

    #[test]
    fn given_a_flipped_byte_when_decoding_should_refuse_the_object() {
        let bytes = object().encode().unwrap();
        for at in [9, 20, bytes.len() / 2, bytes.len() - 5] {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x40;
            assert!(
                matches!(
                    PositionsObject::decode(&damaged),
                    Err(PositionsObjectError::ChecksumMismatch { .. })
                ),
                "byte {at}"
            );
        }
    }

    #[test]
    fn given_cut_or_padded_bytes_when_decoding_should_refuse_them() {
        let bytes = object().encode().unwrap();
        for len in [0, 3, 8, 30, bytes.len() - 1] {
            assert!(PositionsObject::decode(&bytes[..len]).is_err(), "{len}");
        }
        let mut padded = bytes[..bytes.len() - CHECKSUM_LEN].to_vec();
        padded.push(0);
        let checksum = crc32c::crc32c(&padded);
        padded.extend_from_slice(&checksum.to_le_bytes());
        assert!(matches!(
            PositionsObject::decode(&padded),
            Err(PositionsObjectError::WrongLength { .. })
        ));
    }

    #[test]
    fn given_another_magic_when_decoding_should_name_the_version() {
        let mut bytes = object().encode().unwrap();
        bytes[..8].copy_from_slice(b"IGGYPOS1");
        assert!(matches!(
            PositionsObject::decode(&bytes),
            Err(PositionsObjectError::UnsupportedVersion(_))
        ));
    }

    #[test]
    fn given_an_unknown_kind_when_decoding_should_refuse_it() {
        let mut object = object();
        object.partitions.retain(|id, _| *id == 0);
        object
            .partitions
            .get_mut(&0)
            .unwrap()
            .retain(|holder, _| *holder == group("billing"));
        let mut bytes = object.encode().unwrap();
        let kind_at = bytes.len() - CHECKSUM_LEN - size_of::<u64>() - 1;
        bytes[kind_at] = 9;
        let body_len = bytes.len() - CHECKSUM_LEN;
        let checksum = crc32c::crc32c(&bytes[..body_len]);
        bytes[body_len..].copy_from_slice(&checksum.to_le_bytes());

        assert_eq!(
            PositionsObject::decode(&bytes),
            Err(PositionsObjectError::InvalidField("kind"))
        );
    }

    #[test]
    fn given_an_unknown_holder_when_decoding_should_refuse_it() {
        let mut object = object();
        object.partitions.retain(|id, _| *id == 0);
        object
            .partitions
            .get_mut(&0)
            .unwrap()
            .retain(|holder, _| *holder == PositionHolder::Consumer(7));
        let mut bytes = object.encode().unwrap();
        let holder_at = bytes.len()
            - CHECKSUM_LEN
            - size_of::<u64>()
            - 1
            - size_of::<u64>()
            - size_of::<u32>()
            - 1;
        assert_eq!(bytes[holder_at], HOLDER_CONSUMER);
        bytes[holder_at] = 3;
        let body_len = bytes.len() - CHECKSUM_LEN;
        let checksum = crc32c::crc32c(&bytes[..body_len]);
        bytes[body_len..].copy_from_slice(&checksum.to_le_bytes());

        assert_eq!(
            PositionsObject::decode(&bytes),
            Err(PositionsObjectError::InvalidField("holder"))
        );
    }

    #[test]
    fn given_holders_when_ordering_should_put_groups_then_external_groups_then_consumers() {
        let ordered = [
            group("a"),
            group("z"),
            PositionHolder::ExternalGroup("a".to_owned()),
            PositionHolder::Consumer(0),
            PositionHolder::Consumer(9),
        ];
        for pair in ordered.windows(2) {
            assert!(pair[0] < pair[1], "{pair:?}");
        }
        let bytes = object().encode().unwrap();
        let decoded = PositionsObject::decode(&bytes).unwrap();
        let holders: Vec<_> = decoded.partitions[&0].keys().cloned().collect();
        assert_eq!(holders.last(), Some(&PositionHolder::Consumer(7)));
    }

    #[test]
    fn given_an_object_of_another_node_when_decoding_under_a_key_should_refuse_it() {
        let object = object();
        let bytes = object.encode().unwrap();
        let other = PositionsKey {
            replica: 0,
            ..object.key
        };
        assert!(matches!(
            PositionsObject::decode_under(&other, &bytes),
            Err(PositionsObjectError::KeyMismatch { .. })
        ));
    }

    #[test]
    fn given_too_many_holders_when_encoding_should_refuse_the_partition() {
        let mut object = object();
        let holders = (0..=POSITIONS_PER_PARTITION_MAX)
            .map(|index| {
                (
                    group(&format!("group-{index:05}")),
                    GeoPosition {
                        reset: 0,
                        value: PositionValue::Offset(1),
                    },
                )
            })
            .collect();
        object.partitions.insert(9, holders);
        assert_eq!(
            object.encode(),
            Err(PositionsObjectError::TooManyHolders(
                POSITIONS_PER_PARTITION_MAX + 1
            ))
        );
    }

    #[test]
    fn given_positions_when_ordering_should_put_the_reset_before_the_value() {
        let position = |reset, value| GeoPosition { reset, value };
        let ordered = [
            position(0, PositionValue::Deleted),
            position(0, PositionValue::Unset),
            position(0, PositionValue::Offset(0)),
            position(0, PositionValue::Offset(500)),
            position(1, PositionValue::Deleted),
            position(1, PositionValue::Offset(3)),
            position(2, PositionValue::Unset),
        ];
        for pair in ordered.windows(2) {
            assert!(pair[0] < pair[1], "{pair:?}");
        }
    }
}
