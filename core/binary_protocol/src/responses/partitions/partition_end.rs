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
use crate::primitives::partition_history::PartitionContext;
use bytes::{BufMut, BytesMut};

/// `GetPartitionEnd` response.
///
/// Wire format, 36 bytes:
/// ```text
/// [partition_id:4 LE][end:8 LE][context:24]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionEndResponse {
    /// Partition id within the topic.
    pub partition_id: u32,
    /// The offset that the next message of the partition takes: one past
    /// the newest committed message, also after retention removed it, and
    /// 0 while no message of the partition ever committed.
    pub end: u64,
    /// Context of the partition incarnation that answered.
    pub context: PartitionContext,
}

impl PartitionEndResponse {
    /// Size of the response.
    pub const SIZE: usize = 4 + 8 + PartitionContext::ENCODED_SIZE;
}

impl WireEncode for PartitionEndResponse {
    fn encoded_size(&self) -> usize {
        Self::SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.partition_id);
        buf.put_u64_le(self.end);
        self.context.encode(buf);
    }
}

impl WireDecode for PartitionEndResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let partition_id = read_u32_le(buf, 0)?;
        let end = read_u64_le(buf, 4)?;
        let (context, _) = PartitionContext::decode(&buf[12..])?;
        Ok((
            Self {
                partition_id,
                end,
                context,
            },
            Self::SIZE,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response() -> PartitionEndResponse {
        PartitionEndResponse {
            partition_id: 3,
            end: u64::MAX,
            context: PartitionContext {
                incarnation: 5,
                owner_generation: 0,
                metadata_op: 9,
            },
        }
    }

    #[test]
    fn given_a_response_when_round_tripping_should_keep_every_field() {
        let response = response();
        let bytes = response.to_bytes();
        assert_eq!(bytes.len(), PartitionEndResponse::SIZE);
        let (decoded, consumed) = PartitionEndResponse::decode(&bytes).unwrap();
        assert_eq!(consumed, PartitionEndResponse::SIZE);
        assert_eq!(decoded, response);
    }

    #[test]
    fn given_a_truncated_response_when_decoding_should_fail() {
        let bytes = response().to_bytes();
        for end in 0..bytes.len() {
            assert!(
                PartitionEndResponse::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }
}
