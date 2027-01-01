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

/// `DeleteConsumerOffset`, code 122.
pub mod delete_consumer_offset;
/// `GetConsumerOffset`, code 120.
pub mod get_consumer_offset;
/// `GetGeoPositions`, code 125: the consumer positions a node holds of one log of a `geo_link`
/// topic.
pub mod get_geo_positions;
/// `StoreConsumerOffset`, code 121.
pub mod store_consumer_offset;

pub use delete_consumer_offset::DeleteConsumerOffsetRequest;
pub use get_consumer_offset::GetConsumerOffsetRequest;
pub use get_geo_positions::GetGeoPositionsRequest;
pub use store_consumer_offset::{StoreConsumerOffsetRequest, StoreLinkOffsetRequest};

/// Server projection appends this immutable owner token to replicated offset bodies.
pub const PREPARED_OWNER_GENERATION_SIZE: usize = size_of::<u64>();
/// Revision 28 replicas prefix offset prepares with a byte outside the three valid consumer kinds.
pub const PREPARED_OFFSET_TAG: u8 = 0xff;
/// Bytes added to the client request for the replica tag and owner generation.
pub const PREPARED_OFFSET_OVERHEAD: usize = PREPARED_OWNER_GENERATION_SIZE + 1;

/// Split a partition-log body from its owner generation without accepting a truncated token.
///
/// # Errors
/// Returns an error when the prepared offset context is incomplete.
pub fn split_prepared_offset(body: &[u8]) -> Result<(&[u8], u64), crate::WireError> {
    let offset = body
        .len()
        .checked_sub(PREPARED_OWNER_GENERATION_SIZE)
        .ok_or(crate::WireError::UnexpectedEof {
            offset: 0,
            need: PREPARED_OWNER_GENERATION_SIZE,
            have: body.len(),
        })?;
    let payload = &body[..offset];
    let request = payload
        .strip_prefix(&[PREPARED_OFFSET_TAG])
        .unwrap_or(payload);
    Ok((request, crate::codec::read_u64_le(body, offset)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WireIdentifier;
    use crate::codec::{WireDecode, WireEncode};
    use crate::primitives::ack_level::AckLevel;
    use crate::primitives::consumer::WireConsumer;

    #[test]
    fn given_prepared_offset_bodies_when_splitting_should_return_body_and_generation() {
        let generation = [8, 7, 6, 5, 4, 3, 2, 1];
        let mut prepared = vec![0xA1, 0xA2, 0xA3];
        prepared.extend_from_slice(&generation);
        assert_eq!(
            split_prepared_offset(&prepared),
            Ok((&[0xA1, 0xA2, 0xA3][..], 0x0102_0304_0506_0708))
        );
        prepared.insert(0, PREPARED_OFFSET_TAG);
        assert_eq!(
            split_prepared_offset(&prepared),
            Ok((&[0xA1, 0xA2, 0xA3][..], 0x0102_0304_0506_0708))
        );
        assert_eq!(
            split_prepared_offset(&generation),
            Ok((&[][..], 0x0102_0304_0506_0708))
        );
        assert_eq!(
            split_prepared_offset(&generation[1..]),
            Err(crate::WireError::UnexpectedEof {
                offset: 0,
                need: 8,
                have: 7
            })
        );
    }

    #[test]
    fn offset_writes_share_the_routing_request_prefix() {
        let identifiers = [
            WireIdentifier::numeric(7),
            WireIdentifier::named("named-resource").unwrap(),
        ];
        for consumer_id in &identifiers {
            for consumer in [
                WireConsumer::consumer(consumer_id.clone()),
                WireConsumer::consumer_group(consumer_id.clone()),
            ] {
                for stream_id in &identifiers {
                    for topic_id in &identifiers {
                        for partition_id in [None, Some(0), Some(u32::MAX)] {
                            let route = GetConsumerOffsetRequest {
                                consumer: consumer.clone(),
                                stream_id: stream_id.clone(),
                                topic_id: topic_id.clone(),
                                partition_id,
                            };
                            for ack in [AckLevel::NoAck, AckLevel::Quorum] {
                                let store = StoreConsumerOffsetRequest {
                                    consumer: consumer.clone(),
                                    stream_id: stream_id.clone(),
                                    topic_id: topic_id.clone(),
                                    partition_id,
                                    offset: u64::MAX,
                                    ack,
                                }
                                .to_bytes();
                                let delete = DeleteConsumerOffsetRequest {
                                    consumer: consumer.clone(),
                                    stream_id: stream_id.clone(),
                                    topic_id: topic_id.clone(),
                                    partition_id,
                                    ack,
                                }
                                .to_bytes();
                                for payload in [store, delete] {
                                    let (decoded, consumed) =
                                        GetConsumerOffsetRequest::decode(&payload).unwrap();
                                    assert_eq!(decoded, route);
                                    assert_eq!(consumed, route.encoded_size());
                                    assert_eq!(&payload[..consumed], route.to_bytes().as_ref());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
