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
use crate::WireIdentifier;
use crate::codec::{WireDecode, WireEncode, read_u32_le};
use bytes::{BufMut, BytesMut};

/// `GetPartitionEnd` request: where the log of one partition ends.
///
/// Wire format:
/// ```text
/// [stream_id][topic_id][partition_id:4 LE]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetPartitionEndRequest {
    /// Stream, by numeric id or by name.
    pub stream_id: WireIdentifier,
    /// Topic within the stream, by numeric id or by name.
    pub topic_id: WireIdentifier,
    /// Partition id within the topic.
    pub partition_id: u32,
}

impl WireEncode for GetPartitionEndRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size() + self.topic_id.encoded_size() + 4
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        buf.put_u32_le(self.partition_id);
    }
}

impl WireDecode for GetPartitionEndRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (stream_id, stream_id_size) = WireIdentifier::decode(buf)?;
        let mut pos = stream_id_size;
        let (topic_id, topic_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_size;
        let partition_id = read_u32_le(buf, pos)?;
        Ok((
            Self {
                stream_id,
                topic_id,
                partition_id,
            },
            pos + 4,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> GetPartitionEndRequest {
        GetPartitionEndRequest {
            stream_id: WireIdentifier::named("stream-1").unwrap(),
            topic_id: WireIdentifier::numeric(20),
            partition_id: 7,
        }
    }

    #[test]
    fn given_a_request_when_round_tripping_should_keep_every_field() {
        let request = request();
        let bytes = request.to_bytes();
        assert_eq!(bytes.len(), request.encoded_size());
        let (decoded, consumed) = GetPartitionEndRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, request);
    }

    #[test]
    fn given_a_truncated_request_when_decoding_should_fail() {
        let bytes = request().to_bytes();
        for end in 0..bytes.len() {
            assert!(
                GetPartitionEndRequest::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }
}
