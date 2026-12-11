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

/// `GetShadowPartition` request: where the answering cluster holds the
/// linked shadow of one partition of a `geo_link` topic.
///
/// The partition is named as its origin wrote it, so a peer cannot answer
/// with the shadow of another topic that had the same name.
///
/// Wire format:
/// ```text
/// [origin_len:1][origin:N][stream_id:8 LE][topic_id:8 LE][created_revision:8 LE]
/// [origin_cluster_uid:16 LE][successor_cluster_uid:16 LE][partition_id:4 LE]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetShadowPartitionRequest {
    /// The `geo.origin` of the cluster that wrote the log, 1 to 255 bytes.
    pub origin: String,
    /// The stream id in the origin.
    pub stream_id: u64,
    /// The topic id in the origin, which a shadow topic keeps.
    pub topic_id: u64,
    /// The revision at which the origin created the topic's partitions.
    pub created_revision: u64,
    /// The `cluster_uid` of the cluster that wrote the log.
    pub origin_cluster_uid: u128,
    /// The `cluster_uid` of the cluster that recovers it. A shadow stream
    /// that follows it already came from `origin_cluster_uid` too.
    pub successor_cluster_uid: u128,
    /// The partition id in the origin.
    pub partition_id: u32,
}

// origin_len + stream_id + topic_id + created_revision + origin_cluster_uid
// + successor_cluster_uid + partition_id
const FIXED_SIZE: usize = 1 + 8 + 8 + 8 + 16 + 16 + 4;

impl WireEncode for GetShadowPartitionRequest {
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
        buf.put_u128_le(self.successor_cluster_uid);
        buf.put_u32_le(self.partition_id);
    }
}

impl WireDecode for GetShadowPartitionRequest {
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
            successor_cluster_uid: read_u128_le(buf, pos + 40)?,
            partition_id: read_u32_le(buf, pos + 56)?,
        };
        Ok((request, pos + 60))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> GetShadowPartitionRequest {
        GetShadowPartitionRequest {
            origin: "dc-a".to_owned(),
            stream_id: 3,
            topic_id: 7,
            created_revision: 41,
            origin_cluster_uid: u128::MAX - 5,
            successor_cluster_uid: 9,
            partition_id: 17,
        }
    }

    #[test]
    fn given_a_request_when_round_tripping_should_keep_every_field() {
        let request = request();
        let bytes = request.to_bytes();
        assert_eq!(bytes.len(), request.encoded_size());
        let (decoded, consumed) = GetShadowPartitionRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
    }

    #[test]
    fn given_a_truncated_request_when_decoding_should_fail() {
        let bytes = request().to_bytes();
        for end in 0..bytes.len() {
            assert!(
                GetShadowPartitionRequest::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn given_an_empty_origin_when_decoding_should_fail() {
        let mut bytes = request().to_bytes().to_vec();
        bytes[0] = 0;
        assert!(GetShadowPartitionRequest::decode(&bytes).is_err());
    }
}
