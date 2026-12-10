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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u32_le, read_u64_le};
use bytes::{BufMut, BytesMut};

const STATE_NOT_HELD: u8 = 0;
const STATE_HELD: u8 = 1;

/// `GetShadowPartition` response.
///
/// Wire format:
/// ```text
/// [state:1]
/// state 0, the cluster holds no linked shadow of the partition: nothing more
/// state 1: [stream_id:4 LE][topic_id:4 LE][incarnation:8 LE]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowPartitionResponse {
    /// The cluster holds no linked shadow of the partition.
    NotHeld,
    /// The shadow partition, by the ids of its stream and topic in the
    /// answering cluster and the revision it created the partition at,
    /// which a fetch pins as the partition's incarnation.
    Held {
        /// The id of the shadow stream in the answering cluster.
        stream_id: u32,
        /// The id of the shadow topic in the answering cluster.
        topic_id: u32,
        /// The revision the answering cluster created the partition at.
        incarnation: u64,
    },
}

impl WireEncode for ShadowPartitionResponse {
    fn encoded_size(&self) -> usize {
        match self {
            Self::NotHeld => 1,
            Self::Held { .. } => 1 + 4 + 4 + 8,
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::NotHeld => buf.put_u8(STATE_NOT_HELD),
            Self::Held {
                stream_id,
                topic_id,
                incarnation,
            } => {
                buf.put_u8(STATE_HELD);
                buf.put_u32_le(*stream_id);
                buf.put_u32_le(*topic_id);
                buf.put_u64_le(*incarnation);
            }
        }
    }
}

impl WireDecode for ShadowPartitionResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        match read_u8(buf, 0)? {
            STATE_NOT_HELD => Ok((Self::NotHeld, 1)),
            STATE_HELD => Ok((
                Self::Held {
                    stream_id: read_u32_le(buf, 1)?,
                    topic_id: read_u32_le(buf, 5)?,
                    incarnation: read_u64_le(buf, 9)?,
                },
                17,
            )),
            other => Err(WireError::Validation(
                format!("unknown shadow partition state {other}").into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_each_answer_when_round_tripping_should_keep_it() {
        for response in [
            ShadowPartitionResponse::NotHeld,
            ShadowPartitionResponse::Held {
                stream_id: 4,
                topic_id: 7,
                incarnation: u64::MAX - 1,
            },
        ] {
            let bytes = response.to_bytes();
            assert_eq!(bytes.len(), response.encoded_size());
            assert_eq!(
                ShadowPartitionResponse::decode(&bytes).unwrap(),
                (response, bytes.len())
            );
            for end in 0..bytes.len() {
                assert!(ShadowPartitionResponse::decode(&bytes[..end]).is_err());
            }
        }
        assert!(ShadowPartitionResponse::decode(&[2]).is_err());
    }
}
