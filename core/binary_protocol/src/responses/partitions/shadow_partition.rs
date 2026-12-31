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
const STATE_UNSETTLED: u8 = 2;

/// `GetShadowPartition` response.
///
/// Wire format:
/// ```text
/// [state:1]
/// state 0, the cluster holds no linked shadow of the partition: nothing more
/// state 1: [stream_id:4 LE][topic_id:4 LE][incarnation:8 LE]
/// state 2: [stream_id:4 LE][topic_id:4 LE][incarnation:8 LE]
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
    /// The shadow partition, as [`Self::Held`] names it, whose copy at the
    /// answering node holds messages that it did not commit or apply yet:
    /// a read at that node ends where the shadow ends at least, and batches
    /// can commit past it.
    Unsettled {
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
            Self::Held { .. } | Self::Unsettled { .. } => 1 + 4 + 4 + 8,
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        let (state, stream_id, topic_id, incarnation) = match self {
            Self::NotHeld => {
                buf.put_u8(STATE_NOT_HELD);
                return;
            }
            Self::Held {
                stream_id,
                topic_id,
                incarnation,
            } => (STATE_HELD, stream_id, topic_id, incarnation),
            Self::Unsettled {
                stream_id,
                topic_id,
                incarnation,
            } => (STATE_UNSETTLED, stream_id, topic_id, incarnation),
        };
        buf.put_u8(state);
        buf.put_u32_le(*stream_id);
        buf.put_u32_le(*topic_id);
        buf.put_u64_le(*incarnation);
    }
}

impl WireDecode for ShadowPartitionResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let state = read_u8(buf, 0)?;
        if state == STATE_NOT_HELD {
            return Ok((Self::NotHeld, 1));
        }
        if state != STATE_HELD && state != STATE_UNSETTLED {
            return Err(WireError::Validation(
                format!("unknown shadow partition state {state}").into(),
            ));
        }
        let stream_id = read_u32_le(buf, 1)?;
        let topic_id = read_u32_le(buf, 5)?;
        let incarnation = read_u64_le(buf, 9)?;
        let response = if state == STATE_HELD {
            Self::Held {
                stream_id,
                topic_id,
                incarnation,
            }
        } else {
            Self::Unsettled {
                stream_id,
                topic_id,
                incarnation,
            }
        };
        Ok((response, 17))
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
            ShadowPartitionResponse::Unsettled {
                stream_id: 5,
                topic_id: 8,
                incarnation: u64::MAX - 2,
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
        assert!(ShadowPartitionResponse::decode(&[3]).is_err());
    }

    #[test]
    fn given_an_unsettled_answer_when_encoding_should_lay_it_out_as_a_held_one_under_state_2() {
        let unsettled = ShadowPartitionResponse::Unsettled {
            stream_id: 0x0403_0201,
            topic_id: 0x0807_0605,
            incarnation: 0x100F_0E0D_0C0B_0A09,
        };
        let held = ShadowPartitionResponse::Held {
            stream_id: 0x0403_0201,
            topic_id: 0x0807_0605,
            incarnation: 0x100F_0E0D_0C0B_0A09,
        };

        let bytes = unsettled.to_bytes();

        assert_eq!(
            bytes.as_ref(),
            [2, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
        );
        assert_eq!(bytes[1..], held.to_bytes()[1..]);
    }
}
