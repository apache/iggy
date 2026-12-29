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

//! The manifest object of a partition incarnation: what the store holds of
//! it, for a reader that has the bucket and nothing else.
//!
//! The partition's primary writes it after every object it names is stored.
//! The cluster that writes it never reads it back as a source of truth: its
//! own record is the chain file of each replica. A primary reads back only
//! the writer, to fence a deposed primary, see [`ManifestWriter`].
//!
//! All integers are little-endian:
//!
//! ```text
//! magic | stream_id | topic_id | partition_id | created_revision |
//! published_at                                                      6 x u64
//! writer cluster_uid                                                u128
//! writer view u32 | low 32 bits of configuration epoch              8 bytes
//! flags | floor | trim_point | segment_count                        4 x u64
//! per segment:
//!   start_offset | end_offset | start_timestamp | end_timestamp |
//!   max_timestamp | size                                           6 x u64
//!   crc32c u32 | 4 zero bytes | blake3                             40 bytes
//! crc32c of every byte before it                                   u32
//! ```
//!
//! The magic names the version. A reader refuses a magic it does not know.
//! `IGGYMAN2` is the layout above. `IGGYMAN1` has no writer: `published_at`
//! is followed by `flags`, and it reads as a [`ManifestWriter::default`].
//!
//! `flags` holds one bit for each of: the floor is present, the trim point
//! is present, the segments are keyed by both their offsets, and the
//! partition may hold whole batches that no listed segment holds. A reader
//! ignores the bits it does not know. Bit 4 marks an epoch-aware writer.
//! When set, bits 32 through 63 hold the high half of the epoch. This keeps
//! all offsets unchanged for shadow readers that ignore the writer padding
//! and the flag bits they do not recognize.

use crate::layout::ObjectPrefix;
use crate::segment_metadata::SEGMENT_HASH_LEN;

const MAGIC: u64 = u64::from_le_bytes(*b"IGGYMAN2");
const MAGIC_WITHOUT_WRITER: u64 = u64::from_le_bytes(*b"IGGYMAN1");

const HEADER_WITHOUT_WRITER_LEN: usize = 10 * size_of::<u64>();
const WRITER_LEN: usize = size_of::<u128>() + 2 * size_of::<u32>();
const HEADER_LEN: usize = HEADER_WITHOUT_WRITER_LEN + WRITER_LEN;
const SEGMENT_LEN: usize = 6 * size_of::<u64>() + 2 * size_of::<u32>() + SEGMENT_HASH_LEN;
const CHECKSUM_LEN: usize = size_of::<u32>();

const HAS_WRITER_EPOCH: u64 = 1 << 4;
const EPOCH_HIGH: u64 = u64::MAX << 32;
const HAS_FLOOR: u64 = 1;
const HAS_TRIM_POINT: u64 = 1 << 1;
const SEGMENTS_KEYED_BY_BOTH_OFFSETS: u64 = 1 << 2;
const MAY_HOLD_UNPUBLISHED_WHOLE_BATCHES: u64 = 1 << 3;

/// A segment whose `.log` and `.index` objects the store holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestSegment {
    /// The offset of the segment's first message.
    pub start_offset: u64,
    /// The offset of the segment's last message.
    pub end_offset: u64,
    /// Microseconds since the Unix epoch, like the other two timestamps.
    pub start_timestamp: u64,
    /// The timestamp of the segment's last message.
    pub end_timestamp: u64,
    /// The highest timestamp of the segment's messages, which retention
    /// compares with the expiry.
    pub max_timestamp: u64,
    /// The size of the `.log` object.
    pub size: u64,
    /// CRC32C of the `.log` object's bytes.
    pub crc32c: u32,
    /// BLAKE3 of the `.log` object's bytes.
    pub hash: [u8; SEGMENT_HASH_LEN],
}

/// Who built a manifest: the primary of the partition's consensus group, in
/// one view of one cluster lifetime.
///
/// The primary of a view stores its manifest only over the one it last read
/// or stored, with a conditional put. A put that fails its condition reads
/// the writer of the manifest that the store holds: a later view of the same
/// cluster lifetime deposed this primary, which stops. A writer of an earlier
/// view is replaced. Views restart with a cluster lifetime, so they compare
/// only within one: a writer of another cluster lifetime is replaced only
/// while the store identity object names the cluster of this primary, as it
/// does once that cluster took the store over in an origin recovery. A
/// manifest of a build that wrote no writer reads as the default, view 0,
/// which deposes no writer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ManifestWriter {
    /// The `cluster_uid` of the cluster lifetime, as the store identity
    /// object names it.
    pub cluster_uid: u128,
    /// The configuration epoch of the partition's consensus group.
    pub configuration_epoch: u64,
    /// The view of the partition's consensus group in which the primary
    /// built the manifest.
    pub view: u32,
}

impl ManifestWriter {
    /// Whether a manifest stored by `stored` deposes this writer: a later
    /// `(configuration_epoch, view)` of the same cluster lifetime wrote it.
    #[must_use]
    pub const fn deposed_by(&self, stored: &Self) -> bool {
        stored.cluster_uid == self.cluster_uid
            && (stored.configuration_epoch > self.configuration_epoch
                || (stored.configuration_epoch == self.configuration_epoch
                    && stored.view > self.view))
    }
}

/// What the store holds of one partition incarnation.
///
/// A later manifest of the same incarnation never has a lower floor or a
/// lower trim point, so a reader can tell an older one from a newer one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionManifest {
    /// The partition incarnation, which also names the manifest's key.
    pub prefix: ObjectPrefix,
    /// When the primary built it, in microseconds since the Unix epoch. Two
    /// stores of one primary differ in it, so an S3 etag, a hash of the
    /// bytes, differs too, and an etag never names an older manifest.
    pub published_at: u64,
    /// The primary that built it. A peer, a shadow and a recovery read it
    /// without using it.
    pub writer: ManifestWriter,
    /// The last offset the store holds, `None` while it holds no segment.
    pub floor: Option<u64>,
    /// Every offset at or below it is gone for good, `None` while retention
    /// removed nothing.
    pub trim_point: Option<u64>,
    /// Whether the key of a segment's objects names its last offset as well
    /// as its first, as [`crate::LongTermKey`] does. Otherwise the key names
    /// the first offset alone, as [`crate::SegmentKey`] does. A manifest
    /// written before this flag reads as `false`, which is how its segments
    /// are keyed.
    pub segments_keyed_by_both_offsets: bool,
    /// Whether the partition may have committed whole batches above the
    /// listed segments, which only the disks of its cluster hold: it writes
    /// in the `geo_tiered` mode, or the long-term rewrite has not published
    /// every whole batch it wrote. The partition's primary takes no whole
    /// batch before a manifest of its view that says so is stored, so a
    /// reader that finds `false` knows the listed segments hold every whole
    /// batch the partition acknowledged. Only the cluster that writes the
    /// partition sets it.
    pub may_hold_unpublished_whole_batches: bool,
    /// In offset order. Each one ends at or below the floor and above the
    /// trim point.
    pub segments: Vec<ManifestSegment>,
}

/// Why bytes are not a [`PartitionManifest`] that this build reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ManifestError {
    /// The manifest is shorter than its header and checksum. It holds the
    /// manifest's length.
    #[error("the manifest is {0} bytes, too short for its header and checksum")]
    Truncated(usize),
    /// The magic names a version that this build does not read. It holds the
    /// magic.
    #[error("the manifest starts with {0:#018x}, a version this build does not read")]
    UnsupportedVersion(u64),
    /// The manifest's length is not the length that its segments take.
    #[error("the manifest is {len} bytes, and {segments} segments take {expected}")]
    WrongLength {
        /// The bytes of the manifest.
        len: usize,
        /// The segments that the header says the manifest lists.
        segments: u64,
        /// The bytes that a manifest of that many segments takes.
        expected: u64,
    },
    /// The manifest's bytes do not hash to the checksum at its end.
    #[error("the manifest's checksum is {stored:#010x}, and its bytes hash to {computed:#010x}")]
    ChecksumMismatch {
        /// The checksum that the manifest carries.
        stored: u32,
        /// The CRC32C of the bytes before it.
        computed: u32,
    },
    /// A segment that does not start above the end of the segment before it
    /// and above the trim point, that ends before it starts, or that ends
    /// above the floor or in a manifest without one.
    #[error("the manifest's segment at offset {start_offset} is out of order or outside its range")]
    InvalidSegment {
        /// The first offset of the segment.
        start_offset: u64,
    },
}

impl PartitionManifest {
    /// Size of the encoded manifest including its checksum.
    #[must_use]
    pub const fn encoded_size(&self) -> usize {
        HEADER_LEN + self.segments.len() * SEGMENT_LEN + CHECKSUM_LEN
    }

    /// The manifest's bytes, in the layout of the module docs.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.encoded_size());
        let epoch = self.writer.configuration_epoch;
        let writer_flags = if epoch == 0 {
            0
        } else {
            HAS_WRITER_EPOCH | (epoch & EPOCH_HIGH)
        };
        let flags = if self.floor.is_some() { HAS_FLOOR } else { 0 }
            | if self.trim_point.is_some() {
                HAS_TRIM_POINT
            } else {
                0
            }
            | if self.segments_keyed_by_both_offsets {
                SEGMENTS_KEYED_BY_BOTH_OFFSETS
            } else {
                0
            }
            | if self.may_hold_unpublished_whole_batches {
                MAY_HOLD_UNPUBLISHED_WHOLE_BATCHES
            } else {
                0
            };
        for field in [
            MAGIC,
            self.prefix.stream_id,
            self.prefix.topic_id,
            self.prefix.partition_id,
            self.prefix.created_revision,
            self.published_at,
        ] {
            bytes.extend_from_slice(&field.to_le_bytes());
        }
        bytes.extend_from_slice(&self.writer.cluster_uid.to_le_bytes());
        bytes.extend_from_slice(&self.writer.view.to_le_bytes());
        bytes.extend_from_slice(&epoch.to_le_bytes()[..4]);
        for field in [
            flags | writer_flags,
            self.floor.unwrap_or_default(),
            self.trim_point.unwrap_or_default(),
            self.segments.len() as u64,
        ] {
            bytes.extend_from_slice(&field.to_le_bytes());
        }
        for segment in &self.segments {
            for field in [
                segment.start_offset,
                segment.end_offset,
                segment.start_timestamp,
                segment.end_timestamp,
                segment.max_timestamp,
                segment.size,
            ] {
                bytes.extend_from_slice(&field.to_le_bytes());
            }
            bytes.extend_from_slice(&segment.crc32c.to_le_bytes());
            bytes.extend_from_slice(&[0; size_of::<u32>()]);
            bytes.extend_from_slice(&segment.hash);
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// # Errors
    /// See [`ManifestError`]. A manifest that fails here must not be used in
    /// part.
    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        let Some(magic) = bytes.first_chunk().map(|magic| u64::from_le_bytes(*magic)) else {
            return Err(ManifestError::Truncated(bytes.len()));
        };
        let header_len = match magic {
            MAGIC => HEADER_LEN,
            MAGIC_WITHOUT_WRITER => HEADER_WITHOUT_WRITER_LEN,
            _ => return Err(ManifestError::UnsupportedVersion(magic)),
        };
        if bytes.len() < header_len + CHECKSUM_LEN {
            return Err(ManifestError::Truncated(bytes.len()));
        }
        let mut reader = Reader(&bytes[size_of::<u64>()..]);
        let prefix = ObjectPrefix {
            stream_id: reader.u64(),
            topic_id: reader.u64(),
            partition_id: reader.u64(),
            created_revision: reader.u64(),
        };
        let published_at = reader.u64();
        let mut writer = if magic == MAGIC {
            let cluster_uid = u128::from_le_bytes(reader.take());
            let view = reader.u32();
            ManifestWriter {
                cluster_uid,
                configuration_epoch: u64::from(reader.u32()),
                view,
            }
        } else {
            ManifestWriter::default()
        };
        let flags = reader.u64();
        writer.configuration_epoch = if magic == MAGIC && flags & HAS_WRITER_EPOCH != 0 {
            writer.configuration_epoch | (flags & EPOCH_HIGH)
        } else {
            0
        };
        let floor = reader.u64();
        let trim_point = reader.u64();
        let count = reader.u64();
        let expected = count
            .saturating_mul(SEGMENT_LEN as u64)
            .saturating_add((header_len + CHECKSUM_LEN) as u64);
        if bytes.len() as u64 != expected {
            return Err(ManifestError::WrongLength {
                len: bytes.len(),
                segments: count,
                expected,
            });
        }
        let (body, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
        let stored = u32::from_le_bytes(checksum.try_into().unwrap_or_default());
        let computed = crc32c::crc32c(body);
        if stored != computed {
            return Err(ManifestError::ChecksumMismatch { stored, computed });
        }
        let floor = (flags & HAS_FLOOR != 0).then_some(floor);
        let trim_point = (flags & HAS_TRIM_POINT != 0).then_some(trim_point);
        let mut segments = Vec::with_capacity(usize::try_from(count).unwrap_or_default());
        let mut above = trim_point;
        for _ in 0..count {
            let segment = ManifestSegment {
                start_offset: reader.u64(),
                end_offset: reader.u64(),
                start_timestamp: reader.u64(),
                end_timestamp: reader.u64(),
                max_timestamp: reader.u64(),
                size: reader.u64(),
                crc32c: reader.u32(),
                hash: {
                    // The 4 zero bytes before the hash.
                    let _: u32 = reader.u32();
                    reader.hash()
                },
            };
            let in_order = above.is_none_or(|above| segment.start_offset > above)
                && segment.end_offset >= segment.start_offset
                && floor.is_some_and(|floor| segment.end_offset <= floor);
            if !in_order {
                return Err(ManifestError::InvalidSegment {
                    start_offset: segment.start_offset,
                });
            }
            above = Some(segment.end_offset);
            segments.push(segment);
        }
        Ok(Self {
            prefix,
            published_at,
            writer,
            floor,
            trim_point,
            segments_keyed_by_both_offsets: flags & SEGMENTS_KEYED_BY_BOTH_OFFSETS != 0,
            may_hold_unpublished_whole_batches: flags & MAY_HOLD_UNPUBLISHED_WHOLE_BATCHES != 0,
            segments,
        })
    }
}

/// Reads fields off the front of bytes whose length the caller checked.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> [u8; N] {
        let (field, rest) = self.0.split_at(N);
        self.0 = rest;
        field.try_into().unwrap_or([0; N])
    }

    fn u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take())
    }

    fn u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take())
    }

    fn hash(&mut self) -> [u8; SEGMENT_HASH_LEN] {
        self.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: ObjectPrefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 22,
        partition_id: 0,
        created_revision: 4096,
    };

    fn segment(start_offset: u64, end_offset: u64) -> ManifestSegment {
        ManifestSegment {
            start_offset,
            end_offset,
            start_timestamp: 1_000 + start_offset,
            end_timestamp: 1_000 + end_offset,
            max_timestamp: 1_000 + end_offset,
            size: (end_offset - start_offset + 1) * 100,
            crc32c: u32::try_from(start_offset).unwrap() ^ 0xdead_beef,
            hash: [u8::try_from(start_offset % 251).unwrap(); SEGMENT_HASH_LEN],
        }
    }

    fn manifest() -> PartitionManifest {
        PartitionManifest {
            prefix: PREFIX,
            published_at: 1_700_000_000_000_000,
            writer: WRITER,
            floor: Some(29),
            trim_point: Some(9),
            segments_keyed_by_both_offsets: false,
            may_hold_unpublished_whole_batches: false,
            segments: vec![segment(10, 19), segment(20, 29)],
        }
    }

    const WRITER: ManifestWriter = ManifestWriter {
        cluster_uid: 0x0123_4567_89ab_cdef_0011_2233_4455_6677,
        configuration_epoch: 0,
        view: 7,
    };

    /// Where the `flags` word sits: after the magic, the four ids of the
    /// prefix, `published_at` and the writer.
    const FLAGS_AT: usize = 6 * size_of::<u64>() + size_of::<u128>() + 2 * size_of::<u32>();

    fn flags_of(encoded: &[u8]) -> u64 {
        u64::from_le_bytes(encoded[FLAGS_AT..FLAGS_AT + 8].try_into().unwrap())
    }

    /// `encoded` with `flags` in the place of its own, under a checksum that
    /// matches.
    fn with_flags(encoded: &[u8], flags: u64) -> Vec<u8> {
        let mut bytes = encoded[..encoded.len() - CHECKSUM_LEN].to_vec();
        bytes[FLAGS_AT..FLAGS_AT + 8].copy_from_slice(&flags.to_le_bytes());
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    #[test]
    fn given_segments_keyed_by_both_offsets_when_encoding_and_decoding_should_keep_the_flag() {
        let keyed = PartitionManifest {
            segments_keyed_by_both_offsets: true,
            ..manifest()
        };

        let encoded = keyed.encode();

        assert_eq!(flags_of(&encoded), 0b111);
        assert_eq!(encoded.len(), manifest().encode().len());
        assert_eq!(PartitionManifest::decode(&encoded), Ok(keyed));
    }

    #[test]
    fn given_bytes_written_before_the_key_flag_when_decoding_should_read_segments_keyed_by_their_first_offset()
     {
        let encoded = manifest().encode();

        // The two bits that every earlier build wrote, and no other.
        assert_eq!(flags_of(&encoded), 0b011);
        let decoded = PartitionManifest::decode(&encoded).unwrap();
        assert!(!decoded.segments_keyed_by_both_offsets);
        assert_eq!(decoded, manifest());
    }

    #[test]
    fn given_a_partition_that_may_hold_unpublished_whole_batches_when_encoding_and_decoding_should_keep_the_mark()
     {
        let marked = PartitionManifest {
            may_hold_unpublished_whole_batches: true,
            ..manifest()
        };

        let encoded = marked.encode();

        assert_eq!(flags_of(&encoded), 0b1011);
        assert_eq!(encoded.len(), manifest().encode().len());
        assert_eq!(PartitionManifest::decode(&encoded), Ok(marked));
        assert!(
            !PartitionManifest::decode(&manifest().encode())
                .unwrap()
                .may_hold_unpublished_whole_batches
        );
    }

    #[test]
    fn given_a_flag_bit_this_build_does_not_know_when_decoding_should_ignore_it() {
        let encoded = manifest().encode();

        let later = with_flags(&encoded, flags_of(&encoded) | 1 << 5);

        assert_eq!(PartitionManifest::decode(&later), Ok(manifest()));
    }

    /// The writer sits in the header at a fixed place, after `published_at`,
    /// and comes back whole.
    #[test]
    fn given_a_writer_when_encoding_and_decoding_should_keep_its_cluster_and_view() {
        let encoded = manifest().encode();

        let at = 6 * size_of::<u64>();
        assert_eq!(
            encoded[at..at + 16],
            WRITER.cluster_uid.to_le_bytes(),
            "the cluster_uid follows published_at"
        );
        assert_eq!(encoded[at + 16..at + 20], WRITER.view.to_le_bytes());
        assert_eq!(encoded[at + 20..at + 24], [0; 4]);
        assert_eq!(PartitionManifest::decode(&encoded).unwrap().writer, WRITER);
    }

    #[test]
    fn given_a_configuration_epoch_when_publishing_should_keep_the_previous_manifest_layout() {
        let original = manifest().encode();
        for epoch in [1, u64::from(u32::MAX), 1 << 32, u64::MAX] {
            let moved = PartitionManifest {
                writer: ManifestWriter {
                    configuration_epoch: epoch,
                    ..WRITER
                },
                ..manifest()
            };
            let encoded = moved.encode();
            assert_eq!(encoded.len(), original.len());
            assert_eq!(&encoded[..8], b"IGGYMAN2");
            assert_eq!(flags_of(&encoded) & 0b1111, flags_of(&original));
            let payload = FLAGS_AT + 8..encoded.len() - CHECKSUM_LEN;
            assert_eq!(encoded[payload.clone()], original[payload]);
            assert_eq!(PartitionManifest::decode(&encoded), Ok(moved));
        }
    }

    /// Only a later `(configuration_epoch, view)` of the same cluster lifetime
    /// deposes a writer. Views restart with a lifetime or a newer epoch.
    #[test]
    fn given_stored_writers_when_comparing_should_be_deposed_only_by_a_later_view_of_the_same_cluster()
     {
        let of = |cluster_uid, configuration_epoch, view| ManifestWriter {
            cluster_uid,
            configuration_epoch,
            view,
        };

        assert!(WRITER.deposed_by(&of(WRITER.cluster_uid, 0, 8)));
        assert!(!WRITER.deposed_by(&WRITER));
        assert!(!WRITER.deposed_by(&of(WRITER.cluster_uid, 0, 6)));
        assert!(!WRITER.deposed_by(&of(5, 0, u32::MAX)));
        let epoch_one_low_view = of(WRITER.cluster_uid, 1, 1);
        assert!(WRITER.deposed_by(&epoch_one_low_view));
        assert!(!epoch_one_low_view.deposed_by(&WRITER));
        assert!(epoch_one_low_view.deposed_by(&of(WRITER.cluster_uid, 1, 2)));
        assert!(!epoch_one_low_view.deposed_by(&of(WRITER.cluster_uid, 1, 1)));
    }

    #[test]
    fn given_a_manifest_when_encoding_and_decoding_should_give_it_back() {
        let manifest = manifest();

        let encoded = manifest.encode();

        assert_eq!(&encoded[..8], b"IGGYMAN2");
        assert_eq!(PartitionManifest::decode(&encoded), Ok(manifest));
    }

    /// The bytes of `manifest()` as a build without the writer stores them.
    fn manifest_without_writer() -> Vec<u8> {
        let mut bytes = Vec::new();
        for field in [
            u64::from_le_bytes(*b"IGGYMAN1"),
            PREFIX.stream_id,
            PREFIX.topic_id,
            PREFIX.partition_id,
            PREFIX.created_revision,
            1_700_000_000_000_000,
            0b011,
            29,
            9,
            2,
        ] {
            bytes.extend_from_slice(&field.to_le_bytes());
        }
        for segment in [segment(10, 19), segment(20, 29)] {
            for field in [
                segment.start_offset,
                segment.end_offset,
                segment.start_timestamp,
                segment.end_timestamp,
                segment.max_timestamp,
                segment.size,
            ] {
                bytes.extend_from_slice(&field.to_le_bytes());
            }
            bytes.extend_from_slice(&segment.crc32c.to_le_bytes());
            bytes.extend_from_slice(&[0; 4]);
            bytes.extend_from_slice(&segment.hash);
        }
        let checksum = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    #[test]
    fn given_a_manifest_written_without_a_writer_when_decoding_should_read_it_with_a_default_writer()
     {
        let stored = manifest_without_writer();

        let decoded = PartitionManifest::decode(&stored).unwrap();

        assert_eq!(stored.len() + 24, manifest().encode().len());
        assert_eq!(
            decoded,
            PartitionManifest {
                writer: ManifestWriter::default(),
                ..manifest()
            }
        );
        assert!(!WRITER.deposed_by(&decoded.writer));
        assert!(!ManifestWriter::default().deposed_by(&decoded.writer));
    }

    #[test]
    fn given_a_damaged_manifest_written_without_a_writer_when_decoding_should_refuse_it() {
        let stored = manifest_without_writer();

        for byte in 0..stored.len() {
            let mut damaged = stored.clone();
            damaged[byte] ^= 1;
            assert!(
                PartitionManifest::decode(&damaged).is_err(),
                "a flipped bit in byte {byte} went unnoticed"
            );
        }
        for len in 0..stored.len() {
            assert!(
                PartitionManifest::decode(&stored[..len]).is_err(),
                "a manifest cut to {len} bytes decoded"
            );
        }
    }

    #[test]
    fn given_no_segments_when_encoding_and_decoding_should_keep_the_absent_floor_and_trim_point() {
        let manifest = PartitionManifest {
            prefix: PREFIX,
            published_at: 7,
            writer: ManifestWriter::default(),
            floor: None,
            trim_point: None,
            segments_keyed_by_both_offsets: false,
            may_hold_unpublished_whole_batches: false,
            segments: Vec::new(),
        };

        assert_eq!(PartitionManifest::decode(&manifest.encode()), Ok(manifest));
    }

    #[test]
    fn given_a_floor_of_zero_when_decoding_should_tell_it_from_no_floor() {
        let manifest = PartitionManifest {
            floor: Some(0),
            trim_point: None,
            segments: vec![segment(0, 0)],
            ..manifest()
        };

        assert_eq!(PartitionManifest::decode(&manifest.encode()), Ok(manifest));
    }

    #[test]
    fn given_any_flipped_bit_when_decoding_should_refuse_the_manifest() {
        let encoded = manifest().encode();

        for byte in 0..encoded.len() {
            let mut damaged = encoded.clone();
            damaged[byte] ^= 1;
            assert!(
                PartitionManifest::decode(&damaged).is_err(),
                "a flipped bit in byte {byte} went unnoticed"
            );
        }
    }

    #[test]
    fn given_a_cut_manifest_when_decoding_should_refuse_every_length() {
        let encoded = manifest().encode();

        for len in 0..encoded.len() {
            assert!(
                PartitionManifest::decode(&encoded[..len]).is_err(),
                "a manifest cut to {len} bytes decoded"
            );
        }
    }

    #[test]
    fn given_another_magic_when_decoding_should_report_an_unsupported_version() {
        let mut encoded = manifest().encode();
        encoded[..8].copy_from_slice(b"IGGYMAN4");

        assert_eq!(
            PartitionManifest::decode(&encoded),
            Err(ManifestError::UnsupportedVersion(u64::from_le_bytes(
                *b"IGGYMAN4"
            )))
        );
    }

    #[test]
    fn given_segments_outside_their_range_when_decoding_should_refuse_the_manifest() {
        let cases = [
            (
                "overlapping segments",
                vec![segment(10, 19), segment(19, 29)],
            ),
            (
                "segments out of order",
                vec![segment(20, 29), segment(10, 19)],
            ),
            ("a segment at the trim point", vec![segment(9, 19)]),
            ("a segment above the floor", vec![segment(10, 30)]),
        ];

        for (case, segments) in cases {
            let encoded = PartitionManifest {
                segments,
                ..manifest()
            }
            .encode();

            assert!(
                matches!(
                    PartitionManifest::decode(&encoded),
                    Err(ManifestError::InvalidSegment { .. })
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn given_segments_without_a_floor_when_decoding_should_refuse_the_manifest() {
        let encoded = PartitionManifest {
            floor: None,
            ..manifest()
        }
        .encode();

        assert_eq!(
            PartitionManifest::decode(&encoded),
            Err(ManifestError::InvalidSegment { start_offset: 10 })
        );
    }
}
