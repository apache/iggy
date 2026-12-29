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

use std::hash::Hasher;

use crate::WireError;
use crate::codec::{
    WireDecode, WireEncode, bounded_capacity, read_str, read_u8, read_u32_le, read_u64_le,
};
use bytes::{BufMut, BytesMut};
use twox_hash::XxHash3_64;

/// The most holders one partition of an answer names: up to 4,096 active and
/// 512 recently forgotten holders for each of the three kinds.
pub const GEO_POSITIONS_PER_PARTITION_MAX: usize = 3 * (4_096 + 512);

/// The most bytes of partitions one answer holds. An answer holds at least
/// one partition, and the rest of the log follows in further pages.
pub const GEO_POSITIONS_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// The largest partition: every holder a group with the longest name.
const PARTITION_MAX_SIZE: usize =
    PARTITION_HEADER_SIZE + GEO_POSITIONS_PER_PARTITION_MAX * (1 + 1 + 255 + 8 + 1 + 8);
const _: () = assert!(PARTITION_MAX_SIZE <= GEO_POSITIONS_PAGE_BYTES);

const STATE_NOT_HELD: u8 = 0;
const STATE_UNCHANGED: u8 = 1;
const STATE_POSITIONS: u8 = 2;
const HOLDER_GROUP: u8 = 0;
const HOLDER_EXTERNAL_GROUP: u8 = 1;
const HOLDER_CONSUMER: u8 = 2;
const KIND_DELETED: u8 = 0;
const KIND_UNSET: u8 = 1;
const KIND_OFFSET: u8 = 2;
const KIND_FORGOTTEN_DELETED: u8 = 3;
const KIND_FORGOTTEN_UNSET: u8 = 4;
/// The smallest entry: a holder byte, a plain consumer's id, the reset, the
/// kind and the offset.
const MIN_ENTRY_SIZE: usize = 1 + 4 + 8 + 1 + 8;
const PARTITION_HEADER_SIZE: usize = 4 + 4;

/// `GetGeoPositions` response: what the answering node holds of the log.
///
/// Wire format:
/// ```text
/// [state:1]
/// state 0, the node holds no such log: nothing more
/// state 1, the positions still carry the caller's marker: [marker:8 LE]
/// state 2: [marker:8 LE][more:1][next_partition_id:4 LE][partition_count:4 LE]
///   per partition, ids ascending: [partition_id:4 LE][entry_count:4 LE]
///     per entry, holders ascending:
///       [holder:1] then [name_len:1][name:N] for a group, or [consumer_id:4 LE]
///       [reset:8 LE][kind:1][offset:8 LE]
/// ```
///
/// The holder byte is 0 for a consumer group, 1 for the external offsets of
/// a consumer group and 2 for a plain consumer. The kind is 0 for a deleted
/// group, 1 for a deleted offset, 2 for an offset, 3 for a forgotten deleted
/// group and 4 for a forgotten deleted offset, and the offset is zero unless
/// the kind is 2. A marker is never zero, see [`positions_marker`].
///
/// State 2 carries one page: the partitions from the request's
/// `from_partition_id`, at most [`GEO_POSITIONS_PAGE_BYTES`] of them past the
/// first. `more` is 1 when partitions from `next_partition_id` follow, and 0
/// with `next_partition_id` zero on the last page. The marker is that of every
/// partition the node holds of the log, whatever page carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GeoPositionsResponse {
    /// The node holds no topic of the log for the cluster the request names.
    NotHeld,
    /// The node's positions of the log still carry the request's marker.
    Unchanged {
        /// The marker the request named.
        marker: u64,
    },
    /// The positions the node holds of the log: those of the partitions it
    /// leads, and the last ones it held of the partitions it led before.
    Positions {
        /// The marker of all the positions the node holds of the log, which a
        /// later request can name.
        marker: u64,
        /// The partitions of this page, by ascending id.
        partitions: Vec<GeoPartitionPositions>,
        /// Where the next page starts, `None` on the last page.
        next_partition_id: Option<u32>,
    },
}

/// The positions of one partition of the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeoPartitionPositions {
    /// The partition id in the origin.
    pub partition_id: u32,
    /// One entry per holder, holders ascending.
    pub entries: Vec<GeoPositionEntry>,
}

/// The position of one holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeoPositionEntry {
    /// The consumer or group that holds the position.
    pub holder: GeoHolder,
    /// How many times a cluster moved the holder back.
    pub reset: u64,
    /// The position itself.
    pub value: GeoPositionValue,
}

/// Who holds a position. The order of the variants is the order of the
/// entries on the wire.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum GeoHolder {
    /// The offsets that a consumer group stores as itself, by its name.
    Group(String),
    /// The external offsets of a consumer group, by its name.
    ExternalGroup(String),
    /// A plain consumer, by its id.
    Consumer(u32),
}

/// What a holder's position is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeoPositionValue {
    /// The group was deleted.
    Deleted,
    /// The holder's offset was deleted.
    Unset,
    /// The last offset the holder consumed.
    Offset(u64),
    /// The deleted group was forgotten from a crowded table and is published
    /// only to confirm removal at peers.
    ForgottenDeleted,
    /// The deleted offset was forgotten from a crowded table and is published
    /// only to confirm removal at peers.
    ForgottenUnset,
}

/// The marker of `partitions`: the XXH3 of their encoding, never zero, so a
/// caller that holds no answer yet sends zero.
#[must_use]
pub fn positions_marker(partitions: &[GeoPartitionPositions]) -> u64 {
    let mut encoded = BytesMut::with_capacity(partitions_size(partitions));
    put_partitions(&mut encoded, partitions);
    let mut hasher = XxHash3_64::default();
    hasher.write(&encoded);
    hasher.finish().max(1)
}

impl GeoPartitionPositions {
    /// The bytes of the partition in an answer.
    #[must_use]
    pub fn encoded_size(&self) -> usize {
        PARTITION_HEADER_SIZE
            + self
                .entries
                .iter()
                .map(|entry| entry.holder.encoded_size() + 8 + 1 + 8)
                .sum::<usize>()
    }
}

impl GeoHolder {
    const fn encoded_size(&self) -> usize {
        match self {
            Self::Group(name) | Self::ExternalGroup(name) => 1 + 1 + name.len(),
            Self::Consumer(_) => 1 + 4,
        }
    }
}

impl GeoPositionValue {
    const fn code(self) -> (u8, u64) {
        match self {
            Self::Deleted => (KIND_DELETED, 0),
            Self::Unset => (KIND_UNSET, 0),
            Self::Offset(offset) => (KIND_OFFSET, offset),
            Self::ForgottenDeleted => (KIND_FORGOTTEN_DELETED, 0),
            Self::ForgottenUnset => (KIND_FORGOTTEN_UNSET, 0),
        }
    }

    const fn from_code(kind: u8, offset: u64) -> Option<Self> {
        match (kind, offset) {
            (KIND_DELETED, 0) => Some(Self::Deleted),
            (KIND_UNSET, 0) => Some(Self::Unset),
            (KIND_OFFSET, offset) => Some(Self::Offset(offset)),
            (KIND_FORGOTTEN_DELETED, 0) => Some(Self::ForgottenDeleted),
            (KIND_FORGOTTEN_UNSET, 0) => Some(Self::ForgottenUnset),
            _ => None,
        }
    }
}

fn partitions_size(partitions: &[GeoPartitionPositions]) -> usize {
    4 + partitions
        .iter()
        .map(GeoPartitionPositions::encoded_size)
        .sum::<usize>()
}

/// Group names come from the positions of a partition, which keep them
/// within 255 bytes.
#[expect(
    clippy::cast_possible_truncation,
    reason = "group names stay within 255 bytes"
)]
fn put_partitions(buf: &mut BytesMut, partitions: &[GeoPartitionPositions]) {
    buf.put_u32_le(partitions.len() as u32);
    for partition in partitions {
        buf.put_u32_le(partition.partition_id);
        buf.put_u32_le(partition.entries.len() as u32);
        for entry in &partition.entries {
            match &entry.holder {
                GeoHolder::Group(name) | GeoHolder::ExternalGroup(name) => {
                    buf.put_u8(if matches!(entry.holder, GeoHolder::Group(_)) {
                        HOLDER_GROUP
                    } else {
                        HOLDER_EXTERNAL_GROUP
                    });
                    buf.put_u8(name.len() as u8);
                    buf.put_slice(name.as_bytes());
                }
                GeoHolder::Consumer(consumer_id) => {
                    buf.put_u8(HOLDER_CONSUMER);
                    buf.put_u32_le(*consumer_id);
                }
            }
            let (kind, offset) = entry.value.code();
            buf.put_u64_le(entry.reset);
            buf.put_u8(kind);
            buf.put_u64_le(offset);
        }
    }
}

impl WireEncode for GeoPositionsResponse {
    fn encoded_size(&self) -> usize {
        match self {
            Self::NotHeld => 1,
            Self::Unchanged { .. } => 1 + 8,
            Self::Positions { partitions, .. } => 1 + 8 + 1 + 4 + partitions_size(partitions),
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::NotHeld => buf.put_u8(STATE_NOT_HELD),
            Self::Unchanged { marker } => {
                buf.put_u8(STATE_UNCHANGED);
                buf.put_u64_le(*marker);
            }
            Self::Positions {
                marker,
                partitions,
                next_partition_id,
            } => {
                buf.put_u8(STATE_POSITIONS);
                buf.put_u64_le(*marker);
                buf.put_u8(u8::from(next_partition_id.is_some()));
                buf.put_u32_le(next_partition_id.unwrap_or(0));
                put_partitions(buf, partitions);
            }
        }
    }
}

impl WireDecode for GeoPositionsResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let state = read_u8(buf, 0)?;
        if state == STATE_NOT_HELD {
            return Ok((Self::NotHeld, 1));
        }
        let marker = read_u64_le(buf, 1)?;
        if marker == 0 {
            return Err(WireError::Validation("a positions marker is zero".into()));
        }
        match state {
            STATE_UNCHANGED => Ok((Self::Unchanged { marker }, 9)),
            STATE_POSITIONS => {
                let next_partition_id = match (read_u8(buf, 9)?, read_u32_le(buf, 10)?) {
                    (0, 0) => None,
                    (1, next) => Some(next),
                    _ => {
                        return Err(WireError::Validation(
                            "invalid next page of positions".into(),
                        ));
                    }
                };
                let (partitions, consumed) = decode_partitions(buf, 14)?;
                if let Some(next) = next_partition_id
                    && partitions
                        .last()
                        .is_none_or(|last| last.partition_id >= next)
                {
                    return Err(WireError::Validation(
                        "the next page of positions does not follow this one".into(),
                    ));
                }
                Ok((
                    Self::Positions {
                        marker,
                        partitions,
                        next_partition_id,
                    },
                    consumed,
                ))
            }
            other => Err(WireError::Validation(
                format!("unknown positions state {other}").into(),
            )),
        }
    }
}

fn decode_partitions(
    buf: &[u8],
    start: usize,
) -> Result<(Vec<GeoPartitionPositions>, usize), WireError> {
    let count = read_u32_le(buf, start)? as usize;
    let mut pos = start + 4;
    let mut partitions = Vec::with_capacity(bounded_capacity(
        count,
        buf.len().saturating_sub(pos),
        PARTITION_HEADER_SIZE,
    ));
    for _ in 0..count {
        let partition_id = read_u32_le(buf, pos)?;
        if partitions
            .last()
            .is_some_and(|last: &GeoPartitionPositions| last.partition_id >= partition_id)
        {
            return Err(WireError::Validation(
                "partitions out of order or twice".into(),
            ));
        }
        let entry_count = read_u32_le(buf, pos + 4)? as usize;
        if entry_count > GEO_POSITIONS_PER_PARTITION_MAX {
            return Err(WireError::Validation(
                format!("a partition names {entry_count} holders").into(),
            ));
        }
        pos += PARTITION_HEADER_SIZE;
        let mut entries: Vec<GeoPositionEntry> = Vec::with_capacity(bounded_capacity(
            entry_count,
            buf.len().saturating_sub(pos),
            MIN_ENTRY_SIZE,
        ));
        for _ in 0..entry_count {
            let (holder, after_holder) = decode_holder(buf, pos)?;
            if entries.last().is_some_and(|last| last.holder >= holder) {
                return Err(WireError::Validation(
                    "holders out of order or twice".into(),
                ));
            }
            let reset = read_u64_le(buf, after_holder)?;
            let kind = read_u8(buf, after_holder + 8)?;
            let offset = read_u64_le(buf, after_holder + 9)?;
            let value = GeoPositionValue::from_code(kind, offset).ok_or_else(|| {
                WireError::Validation(format!("unknown position kind {kind}").into())
            })?;
            entries.push(GeoPositionEntry {
                holder,
                reset,
                value,
            });
            pos = after_holder + 17;
        }
        partitions.push(GeoPartitionPositions {
            partition_id,
            entries,
        });
    }
    Ok((partitions, pos))
}

fn decode_holder(buf: &[u8], pos: usize) -> Result<(GeoHolder, usize), WireError> {
    match read_u8(buf, pos)? {
        kind @ (HOLDER_GROUP | HOLDER_EXTERNAL_GROUP) => {
            let len = usize::from(read_u8(buf, pos + 1)?);
            if len == 0 {
                return Err(WireError::Validation("a group name is empty".into()));
            }
            let name = read_str(buf, pos + 2, len)?;
            let holder = if kind == HOLDER_GROUP {
                GeoHolder::Group(name)
            } else {
                GeoHolder::ExternalGroup(name)
            };
            Ok((holder, pos + 2 + len))
        }
        HOLDER_CONSUMER => Ok((GeoHolder::Consumer(read_u32_le(buf, pos + 1)?), pos + 5)),
        other => Err(WireError::Validation(
            format!("unknown position holder {other}").into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(holder: GeoHolder, reset: u64, value: GeoPositionValue) -> GeoPositionEntry {
        GeoPositionEntry {
            holder,
            reset,
            value,
        }
    }

    fn partitions() -> Vec<GeoPartitionPositions> {
        vec![
            GeoPartitionPositions {
                partition_id: 0,
                entries: vec![
                    entry(
                        GeoHolder::Group("billing".to_owned()),
                        2,
                        GeoPositionValue::Offset(41),
                    ),
                    entry(
                        GeoHolder::Group("gone".to_owned()),
                        1,
                        GeoPositionValue::Deleted,
                    ),
                    entry(
                        GeoHolder::Group("old".to_owned()),
                        2,
                        GeoPositionValue::ForgottenDeleted,
                    ),
                    entry(
                        GeoHolder::ExternalGroup("kafka.cg.billing".to_owned()),
                        0,
                        GeoPositionValue::Unset,
                    ),
                    entry(GeoHolder::Consumer(7), 0, GeoPositionValue::Offset(3)),
                    entry(GeoHolder::Consumer(8), 1, GeoPositionValue::ForgottenUnset),
                ],
            },
            GeoPartitionPositions {
                partition_id: 4,
                entries: Vec::new(),
            },
        ]
    }

    #[test]
    fn given_each_state_when_round_tripping_should_keep_every_field() {
        let marker = positions_marker(&partitions());
        for response in [
            GeoPositionsResponse::NotHeld,
            GeoPositionsResponse::Unchanged { marker },
            GeoPositionsResponse::Positions {
                marker,
                partitions: partitions(),
                next_partition_id: None,
            },
            GeoPositionsResponse::Positions {
                marker,
                partitions: partitions(),
                next_partition_id: Some(5),
            },
            GeoPositionsResponse::Positions {
                marker: 1,
                partitions: Vec::new(),
                next_partition_id: None,
            },
        ] {
            let bytes = response.to_bytes();
            assert_eq!(bytes.len(), response.encoded_size());
            let (decoded, consumed) = GeoPositionsResponse::decode(&bytes).unwrap();
            assert_eq!(consumed, bytes.len());
            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn given_a_known_answer_when_encoding_should_match_the_documented_layout() {
        let response = GeoPositionsResponse::Positions {
            marker: 9,
            partitions: vec![GeoPartitionPositions {
                partition_id: 1,
                entries: vec![
                    entry(
                        GeoHolder::Group("g".to_owned()),
                        2,
                        GeoPositionValue::Offset(5),
                    ),
                    entry(GeoHolder::Consumer(3), 0, GeoPositionValue::Deleted),
                ],
            }],
            next_partition_id: Some(8),
        };
        let mut expected = vec![2];
        expected.extend_from_slice(&9_u64.to_le_bytes());
        expected.push(1);
        expected.extend_from_slice(&8_u32.to_le_bytes());
        expected.extend_from_slice(&1_u32.to_le_bytes());
        expected.extend_from_slice(&1_u32.to_le_bytes());
        expected.extend_from_slice(&2_u32.to_le_bytes());
        expected.extend_from_slice(&[0, 1, b'g']);
        expected.extend_from_slice(&2_u64.to_le_bytes());
        expected.push(2);
        expected.extend_from_slice(&5_u64.to_le_bytes());
        expected.push(2);
        expected.extend_from_slice(&3_u32.to_le_bytes());
        expected.extend_from_slice(&0_u64.to_le_bytes());
        expected.push(0);
        expected.extend_from_slice(&0_u64.to_le_bytes());
        assert_eq!(response.to_bytes().as_ref(), expected.as_slice());
        assert_eq!(GeoPositionsResponse::NotHeld.to_bytes().as_ref(), [0]);
    }

    #[test]
    fn given_a_truncated_answer_when_decoding_should_fail() {
        let bytes = GeoPositionsResponse::Positions {
            marker: 3,
            partitions: partitions(),
            next_partition_id: Some(9),
        }
        .to_bytes();
        for end in 0..bytes.len() {
            assert!(
                GeoPositionsResponse::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn given_holders_or_partitions_out_of_order_when_decoding_should_fail() {
        let mut swapped = partitions();
        swapped[0].entries.swap(0, 3);
        let mut twice = partitions();
        twice[1].partition_id = 0;
        for partitions in [swapped, twice] {
            let bytes = GeoPositionsResponse::Positions {
                marker: 1,
                partitions,
                next_partition_id: None,
            }
            .to_bytes();
            assert!(GeoPositionsResponse::decode(&bytes).is_err());
        }
    }

    #[test]
    fn given_an_unknown_state_kind_or_a_zero_marker_when_decoding_should_fail() {
        let mut state = GeoPositionsResponse::Unchanged { marker: 1 }
            .to_bytes()
            .to_vec();
        state[0] = 3;
        let zero = GeoPositionsResponse::Unchanged { marker: 0 }.to_bytes();
        let mut kind = GeoPositionsResponse::Positions {
            marker: 1,
            partitions: vec![GeoPartitionPositions {
                partition_id: 0,
                entries: vec![entry(GeoHolder::Consumer(1), 0, GeoPositionValue::Unset)],
            }],
            next_partition_id: None,
        }
        .to_bytes()
        .to_vec();
        // The kind byte follows the holder and the reset of the only entry.
        let kind_at = 1 + 8 + 5 + 4 + 8 + 5 + 8;
        kind[kind_at] = 9;
        let mut unset_with_offset = kind.clone();
        unset_with_offset[kind_at] = KIND_UNSET;
        unset_with_offset[kind_at + 1] = 1;
        for bytes in [state, zero.to_vec(), kind, unset_with_offset] {
            assert!(GeoPositionsResponse::decode(&bytes).is_err(), "{bytes:?}");
        }
    }

    #[test]
    fn given_a_next_page_that_does_not_follow_when_decoding_should_fail() {
        let page = |next_partition_id| GeoPositionsResponse::Positions {
            marker: 1,
            partitions: partitions(),
            next_partition_id,
        };
        let mut no_more_with_next = page(None).to_bytes().to_vec();
        no_more_with_next[10] = 7;
        let mut unknown_flag = page(Some(5)).to_bytes().to_vec();
        unknown_flag[9] = 2;
        let empty_with_next = GeoPositionsResponse::Positions {
            marker: 1,
            partitions: Vec::new(),
            next_partition_id: Some(0),
        }
        .to_bytes();
        for bytes in [
            page(Some(4)).to_bytes().to_vec(),
            page(Some(1)).to_bytes().to_vec(),
            no_more_with_next,
            unknown_flag,
            empty_with_next.to_vec(),
        ] {
            assert!(GeoPositionsResponse::decode(&bytes).is_err(), "{bytes:?}");
        }
    }

    #[test]
    fn given_positions_when_marking_them_should_differ_on_any_change_and_never_be_zero() {
        let base = positions_marker(&partitions());
        let mut moved = partitions();
        moved[0].entries[0].value = GeoPositionValue::Offset(42);
        let mut reset = partitions();
        reset[0].entries[0].reset = 3;
        assert_ne!(base, positions_marker(&moved));
        assert_ne!(base, positions_marker(&reset));
        assert_eq!(base, positions_marker(&partitions()));
        assert_ne!(positions_marker(&[]), 0);
    }
}
