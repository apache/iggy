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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u32_le, read_u64_le};
use crate::primitives::ack_level::AckLevel;
use crate::primitives::consumer::WireConsumer;
use bytes::{BufMut, BytesMut};

/// `StoreConsumerOffset` request.
///
/// The `ack` byte selects the local fast path only for `NoAck` on a
/// single-replica partition. Replicated partitions use VSR for both values.
///
/// Wire format:
/// ```text
/// [consumer][stream_id][topic_id][partition_flag:1][partition_id:4 LE][offset:8 LE][ack:1]
/// ```
///
/// `partition_id` encoding: a u8 flag (1=Some, 0=None) followed by 4 bytes
/// for the u32 value (0 when None).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreConsumerOffsetRequest {
    /// Consumer or group, see [`WireConsumer`].
    pub consumer: WireConsumer,
    /// Stream, by numeric id or by name.
    pub stream_id: WireIdentifier,
    /// Topic within the stream, by numeric id or by name.
    pub topic_id: WireIdentifier,
    /// Required partition id. The server rejects a request that omits it.
    pub partition_id: Option<u32>,
    /// Offset to store for the consumer.
    pub offset: u64,
    /// When the server replies, see [`AckLevel`]. Decode refuses an unknown code.
    pub ack: AckLevel,
}

impl WireEncode for StoreConsumerOffsetRequest {
    fn encoded_size(&self) -> usize {
        self.consumer.encoded_size()
            + self.stream_id.encoded_size()
            + self.topic_id.encoded_size()
            + 1
            + 4
            + 8
            + 1
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.consumer.encode(buf);
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        if let Some(pid) = self.partition_id {
            buf.put_u8(1);
            buf.put_u32_le(pid);
        } else {
            buf.put_u8(0);
            buf.put_u32_le(0);
        }
        buf.put_u64_le(self.offset);
        buf.put_u8(self.ack.as_u8());
    }
}

impl WireDecode for StoreConsumerOffsetRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let mut pos = 0;
        let (consumer, consumer_size) = WireConsumer::decode(&buf[pos..])?;
        pos += consumer_size;
        let (stream_id, stream_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += stream_id_size;
        let (topic_id, topic_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_size;
        let partition_flag = read_u8(buf, pos)?;
        pos += 1;
        let partition_raw = read_u32_le(buf, pos)?;
        pos += 4;
        let partition_id = if partition_flag == 1 {
            Some(partition_raw)
        } else {
            None
        };
        let offset = read_u64_le(buf, pos)?;
        pos += 8;
        let ack_code = read_u8(buf, pos)?;
        pos += 1;
        let ack = AckLevel::from_code(ack_code)?;
        Ok((
            Self {
                consumer,
                stream_id,
                topic_id,
                partition_id,
                offset,
                ack,
            },
            pos,
        ))
    }
}

/// The `StoreConsumerOffset` of a peer cluster's link, which stores the
/// position of a shadow partition in the link group on the origin.
///
/// The link generation in `owner_generation` of the header holds at most 32
/// bits of the revision that the shadow partition was created at, and a
/// recovered shadow partition takes a revision in microseconds. So the store
/// ends with the full revision. A server older than client protocol 0.12.8
/// would read it as a [`StoreConsumerOffsetRequest`] and ignore the revision,
/// and it refuses a store that names a generation, so a link sends it only
/// to a node bound at 0.12.8 or later.
///
/// Wire format:
/// ```text
/// [consumer][stream_id][topic_id][partition_flag:1][partition_id:4 LE][offset:8 LE][ack:1]
/// [created_revision:8 LE]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreLinkOffsetRequest {
    /// The store of the position.
    pub store: StoreConsumerOffsetRequest,
    /// The `created_revision` of the shadow partition.
    pub created_revision: u64,
}

impl StoreLinkOffsetRequest {
    /// The revision that the `StoreConsumerOffset` body `body` names after
    /// the request. A body that ends with fewer than 8 bytes after it names
    /// none, as the body of a client does.
    #[must_use]
    pub fn revision_of(body: &[u8]) -> Option<u64> {
        let (_, consumed) = StoreConsumerOffsetRequest::decode(body).ok()?;
        read_u64_le(body, consumed).ok()
    }
}

impl WireEncode for StoreLinkOffsetRequest {
    fn encoded_size(&self) -> usize {
        self.store.encoded_size() + size_of::<u64>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.store.encode(buf);
        buf.put_u64_le(self.created_revision);
    }
}

impl WireDecode for StoreLinkOffsetRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (store, store_size) = StoreConsumerOffsetRequest::decode(buf)?;
        let created_revision = read_u64_le(buf, store_size)?;
        Ok((
            Self {
                store,
                created_revision,
            },
            store_size + size_of::<u64>(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link_store() -> StoreLinkOffsetRequest {
        StoreLinkOffsetRequest {
            store: StoreConsumerOffsetRequest {
                consumer: WireConsumer::external_group(WireIdentifier::numeric(3)),
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(2),
                partition_id: Some(0),
                offset: 39,
                ack: AckLevel::Quorum,
            },
            created_revision: 0x0102_0304_0506_0708,
        }
    }

    #[test]
    fn given_a_link_store_when_encoded_should_append_the_revision_after_the_ack() {
        let bytes = link_store().to_bytes();

        assert_eq!(
            &bytes[bytes.len() - 9..],
            &[AckLevel::Quorum.as_u8(), 8, 7, 6, 5, 4, 3, 2, 1]
        );
        let (decoded, consumed) = StoreLinkOffsetRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, link_store());
    }

    #[test]
    fn given_a_link_store_when_an_older_server_decodes_it_should_read_the_store_alone() {
        let bytes = link_store().to_bytes();

        let (decoded, _) = StoreConsumerOffsetRequest::decode(&bytes).unwrap();

        assert_eq!(decoded, link_store().store);
    }

    #[test]
    fn given_a_store_body_when_reading_the_revision_should_name_one_only_after_eight_whole_bytes() {
        let linked = link_store().to_bytes();
        let plain = link_store().store.to_bytes();

        assert_eq!(
            StoreLinkOffsetRequest::revision_of(&linked),
            Some(0x0102_0304_0506_0708)
        );
        assert_eq!(StoreLinkOffsetRequest::revision_of(&plain), None);
        assert_eq!(
            StoreLinkOffsetRequest::revision_of(&linked[..linked.len() - 1]),
            None
        );
    }

    #[test]
    fn roundtrip_with_partition_quorum() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(10),
            topic_id: WireIdentifier::numeric(20),
            partition_id: Some(5),
            offset: 12345,
            ack: AckLevel::Quorum,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = StoreConsumerOffsetRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_without_partition_no_ack() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer_group(WireIdentifier::numeric(3)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: None,
            offset: u64::MAX,
            ack: AckLevel::NoAck,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = StoreConsumerOffsetRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_named_identifiers() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::named("my-consumer").unwrap()),
            stream_id: WireIdentifier::named("stream-1").unwrap(),
            topic_id: WireIdentifier::named("topic-1").unwrap(),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::Quorum,
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = StoreConsumerOffsetRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn ack_byte_is_last() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::NoAck,
        };
        let bytes = req.to_bytes();
        assert_eq!(*bytes.last().unwrap(), AckLevel::NoAck.as_u8());
    }

    #[test]
    fn unknown_ack_rejected() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::Quorum,
        };
        let mut bytes = req.to_bytes().to_vec();
        let last = bytes.len() - 1;
        bytes[last] = 0xFF;
        assert!(StoreConsumerOffsetRequest::decode(&bytes).is_err());
    }

    #[test]
    fn truncated_returns_error() {
        let req = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(1),
            partition_id: Some(1),
            offset: 100,
            ack: AckLevel::Quorum,
        };
        let bytes = req.to_bytes();
        for i in 0..bytes.len() {
            assert!(
                StoreConsumerOffsetRequest::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }
}
