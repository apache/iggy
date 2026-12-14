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
use crate::codec::{
    WireDecode, WireEncode, read_str, read_u8, read_u32_le, read_u64_le, read_u128_le,
};
use bytes::{BufMut, BytesMut};

/// `GetGeoPositions` request: the consumer positions that the answering node
/// holds of one log of a `geo_link` topic.
///
/// A log is named as its origin names it, so every cluster that holds the
/// log, the origin's topic or a shadow topic of it, finds it by the same
/// name.
///
/// The answer holds the partitions from `from_partition_id` up to a bounded
/// size, and names the partition the next request starts from.
///
/// Wire format:
/// ```text
/// [origin_len:1][origin:N][stream_id:8 LE][topic_id:8 LE][created_revision:8 LE]
/// [origin_cluster_uid:16 LE][known_marker:8 LE][from_partition_id:4 LE]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetGeoPositionsRequest {
    /// The `geo.origin` of the cluster that writes the log, 1 to 255 bytes.
    pub origin: String,
    /// The stream id in the origin.
    pub stream_id: u64,
    /// The topic id in the origin, which a shadow topic keeps.
    pub topic_id: u64,
    /// The revision at which the origin created the topic's partitions.
    pub created_revision: u64,
    /// The `cluster_uid` of the cluster that writes the log. A node holds
    /// the log only for this cluster: a shadow topic of an origin that was
    /// built again under the same name holds another log.
    pub origin_cluster_uid: u128,
    /// The marker of the last answer the caller holds of this node, zero for
    /// none. A node whose positions still carry it answers that they are
    /// unchanged.
    pub known_marker: u64,
    /// The lowest partition id the answer holds, zero for the first page.
    pub from_partition_id: u32,
}

// origin_len + stream_id + topic_id + created_revision + origin_cluster_uid + known_marker
// + from_partition_id
const FIXED_SIZE: usize = 1 + 8 + 8 + 8 + 16 + 8 + 4;

impl WireEncode for GetGeoPositionsRequest {
    fn encoded_size(&self) -> usize {
        FIXED_SIZE + self.origin.len()
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "an origin name holds 1 to 255 bytes"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.origin.len() as u8);
        buf.put_slice(self.origin.as_bytes());
        buf.put_u64_le(self.stream_id);
        buf.put_u64_le(self.topic_id);
        buf.put_u64_le(self.created_revision);
        buf.put_u128_le(self.origin_cluster_uid);
        buf.put_u64_le(self.known_marker);
        buf.put_u32_le(self.from_partition_id);
    }
}

impl WireDecode for GetGeoPositionsRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let origin_len = usize::from(read_u8(buf, 0)?);
        if origin_len == 0 {
            return Err(WireError::Validation("the origin name is empty".into()));
        }
        let origin = read_str(buf, 1, origin_len)?;
        let pos = 1 + origin_len;
        let request = Self {
            origin,
            stream_id: read_u64_le(buf, pos)?,
            topic_id: read_u64_le(buf, pos + 8)?,
            created_revision: read_u64_le(buf, pos + 16)?,
            origin_cluster_uid: read_u128_le(buf, pos + 24)?,
            known_marker: read_u64_le(buf, pos + 40)?,
            from_partition_id: read_u32_le(buf, pos + 48)?,
        };
        Ok((request, pos + 52))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> GetGeoPositionsRequest {
        GetGeoPositionsRequest {
            origin: "dc-a".to_owned(),
            stream_id: 3,
            topic_id: 7,
            created_revision: 41,
            origin_cluster_uid: u128::MAX - 5,
            known_marker: 0x0102_0304_0506_0708,
            from_partition_id: 17,
        }
    }

    #[test]
    fn given_a_request_when_round_tripping_should_keep_every_field() {
        let request = request();
        let bytes = request.to_bytes();
        assert_eq!(bytes.len(), request.encoded_size());
        let (decoded, consumed) = GetGeoPositionsRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
    }

    #[test]
    fn given_a_known_request_when_encoding_should_match_the_documented_layout() {
        let request = GetGeoPositionsRequest {
            origin: "a".to_owned(),
            stream_id: 1,
            topic_id: 2,
            created_revision: 3,
            origin_cluster_uid: 4,
            known_marker: 5,
            from_partition_id: 6,
        };
        let mut expected = vec![1, b'a'];
        for field in [1_u64, 2, 3] {
            expected.extend_from_slice(&field.to_le_bytes());
        }
        expected.extend_from_slice(&4_u128.to_le_bytes());
        expected.extend_from_slice(&5_u64.to_le_bytes());
        expected.extend_from_slice(&6_u32.to_le_bytes());
        assert_eq!(request.to_bytes().as_ref(), expected.as_slice());
    }

    #[test]
    fn given_a_truncated_request_when_decoding_should_fail() {
        let bytes = request().to_bytes();
        for end in 0..bytes.len() {
            assert!(
                GetGeoPositionsRequest::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn given_an_empty_origin_when_decoding_should_fail() {
        let mut bytes = request().to_bytes().to_vec();
        bytes[0] = 0;
        assert!(GetGeoPositionsRequest::decode(&bytes).is_err());
    }
}
