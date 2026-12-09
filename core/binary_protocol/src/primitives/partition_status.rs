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

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_u32_le, read_u64_le};
use bytes::{BufMut, BytesMut};

/// One partition as its primary last reported it: the voter set and view it
/// leads, the op it had committed, and its counters. The body of a metadata
/// probe or reply is a run of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionStatusEntry {
    /// Packed stream, topic and partition key of [`crate::namespace`].
    pub namespace: u64,
    /// Metadata creation revision of the partition. It changes when a partition id is reused.
    pub created_revision: u64,
    /// The configuration epoch of the group that leads `view`. A sealed source
    /// can still change views after its cut, so only this orders its views
    /// against the target's.
    pub configuration_epoch: u64,
    /// View that the reporting primary leads in the partition group.
    pub view: u32,
    /// Commit op of the partition group on the primary.
    pub commit: u64,
    /// Current offset of the partition.
    pub current_offset: u64,
    /// Messages stored in the partition.
    pub messages_count: u64,
    /// Bytes stored in the partition.
    pub size_bytes: u64,
    /// Segments of the partition.
    pub segments_count: u32,
    /// Nodes the primary counts in sync, bit `n` for node `n`, itself included.
    pub in_sync_nodes: u32,
}

impl PartitionStatusEntry {
    /// Wire size in bytes: seven little-endian `u64` and three little-endian `u32` fields.
    pub const ENCODED_SIZE: usize = 68;
}

impl WireEncode for PartitionStatusEntry {
    fn encoded_size(&self) -> usize {
        Self::ENCODED_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.namespace);
        buf.put_u64_le(self.created_revision);
        buf.put_u64_le(self.configuration_epoch);
        buf.put_u32_le(self.view);
        buf.put_u64_le(self.commit);
        buf.put_u64_le(self.current_offset);
        buf.put_u64_le(self.messages_count);
        buf.put_u64_le(self.size_bytes);
        buf.put_u32_le(self.segments_count);
        buf.put_u32_le(self.in_sync_nodes);
    }
}

impl WireDecode for PartitionStatusEntry {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        if buf.len() < Self::ENCODED_SIZE {
            return Err(WireError::UnexpectedEof {
                offset: 0,
                need: Self::ENCODED_SIZE,
                have: buf.len(),
            });
        }
        Ok((
            Self {
                namespace: read_u64_le(buf, 0)?,
                created_revision: read_u64_le(buf, 8)?,
                configuration_epoch: read_u64_le(buf, 16)?,
                view: read_u32_le(buf, 24)?,
                commit: read_u64_le(buf, 28)?,
                current_offset: read_u64_le(buf, 36)?,
                messages_count: read_u64_le(buf, 44)?,
                size_bytes: read_u64_le(buf, 52)?,
                segments_count: read_u32_le(buf, 60)?,
                in_sync_nodes: read_u32_le(buf, 64)?,
            },
            Self::ENCODED_SIZE,
        ))
    }
}

/// Encode `entries` as one body, in one allocation.
#[must_use]
pub fn encode_status_entries(entries: &[PartitionStatusEntry]) -> bytes::Bytes {
    let mut body = BytesMut::with_capacity(entries.len() * PartitionStatusEntry::ENCODED_SIZE);
    for entry in entries {
        entry.encode(&mut body);
    }
    body.freeze()
}

/// Decode a body that is nothing but entries.
///
/// # Errors
/// A body whose length is not a whole number of entries.
pub fn decode_status_entries(body: &[u8]) -> Result<Vec<PartitionStatusEntry>, WireError> {
    if !body
        .len()
        .is_multiple_of(PartitionStatusEntry::ENCODED_SIZE)
    {
        return Err(WireError::Validation(
            "partition status body is not a whole number of entries".into(),
        ));
    }
    body.as_chunks::<{ PartitionStatusEntry::ENCODED_SIZE }>()
        .0
        .iter()
        .map(|chunk| PartitionStatusEntry::decode(chunk).map(|(entry, _)| entry))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_entries_when_encoding_should_roundtrip_and_refuse_partial_ones() {
        let entries = [
            PartitionStatusEntry {
                namespace: 0x0102_0304_0506_0708,
                created_revision: 9,
                configuration_epoch: 0x1112_1314_1516_1718,
                view: 10,
                commit: 15,
                current_offset: 11,
                messages_count: 12,
                size_bytes: 13,
                segments_count: 14,
                in_sync_nodes: 0b101,
            },
            PartitionStatusEntry {
                namespace: 1,
                created_revision: u64::MAX,
                configuration_epoch: u64::MAX,
                view: u32::MAX,
                commit: u64::MAX,
                current_offset: u64::MAX,
                messages_count: 0,
                size_bytes: 0,
                segments_count: u32::MAX,
                in_sync_nodes: u32::MAX,
            },
        ];
        let body = encode_status_entries(&entries);
        assert_eq!(body.len(), 2 * PartitionStatusEntry::ENCODED_SIZE);
        assert_eq!(
            body[16..24],
            0x1112_1314_1516_1718_u64.to_le_bytes(),
            "the epoch follows the incarnation"
        );
        assert_eq!(body[24..28], 10_u32.to_le_bytes());
        assert_eq!(decode_status_entries(&body).unwrap(), entries);
        assert!(decode_status_entries(&body[..body.len() - 1]).is_err());
        assert_eq!(decode_status_entries(&[]).unwrap(), []);
    }

    /// An entry at the head of a longer buffer takes its own 68 bytes. A
    /// buffer one byte short is refused before any field is read.
    #[test]
    fn given_a_buffer_around_one_entry_when_decoding_should_take_exactly_its_bytes() {
        let entry = PartitionStatusEntry {
            namespace: 1,
            created_revision: 2,
            configuration_epoch: 10,
            view: 3,
            commit: 4,
            current_offset: 5,
            messages_count: 6,
            size_bytes: 7,
            segments_count: 8,
            in_sync_nodes: 9,
        };
        let mut bytes = entry.to_bytes().to_vec();
        assert_eq!((entry.encoded_size(), bytes.len()), (68, 68));

        bytes.push(0xff);
        assert_eq!(PartitionStatusEntry::decode(&bytes), Ok((entry, 68)));
        assert_eq!(
            PartitionStatusEntry::decode(&bytes[..67]),
            Err(WireError::UnexpectedEof {
                offset: 0,
                need: 68,
                have: 67
            })
        );
    }
}
