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
use crate::codec::{WireDecode, WireEncode, read_u64_le};
use crate::primitives::identifier::WireName;
use bytes::{BufMut, BytesMut};

/// `CreateConsumerGroup` request.
///
/// Wire format: `[stream_id][topic_id][name_len:1][name:N]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateConsumerGroupRequest {
    /// Stream, by numeric id or by name.
    pub stream_id: WireIdentifier,
    /// Topic within the stream, by numeric id or by name.
    pub topic_id: WireIdentifier,
    /// Consumer group name, 1 to 255 bytes.
    pub name: WireName,
}

impl WireEncode for CreateConsumerGroupRequest {
    fn encoded_size(&self) -> usize {
        self.stream_id.encoded_size() + self.topic_id.encoded_size() + self.name.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.stream_id.encode(buf);
        self.topic_id.encode(buf);
        self.name.encode(buf);
    }
}

impl WireDecode for CreateConsumerGroupRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let mut pos = 0;
        let (stream_id, stream_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += stream_id_size;
        let (topic_id, topic_id_size) = WireIdentifier::decode(&buf[pos..])?;
        pos += topic_id_size;
        let (name, name_size) = WireName::decode(&buf[pos..])?;
        pos += name_size;
        Ok((
            Self {
                stream_id,
                topic_id,
                name,
            },
            pos,
        ))
    }
}

/// The `CreateConsumerGroup` request of a peer cluster's link group.
///
/// It names the revision that the origin created the topic at, and the
/// server creates no group on a topic of another revision, as on one
/// deleted and created again under the same id. A server older than client
/// protocol 0.12.8 would read it as a [`CreateConsumerGroupRequest`] and
/// commit the revision unchecked, which a later build that replays the op
/// checks, so a link sends it only to a node bound at 0.12.8 or later.
///
/// Wire format: `[stream_id][topic_id][name_len:1][name:N][created_revision:8]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateLinkGroupRequest {
    /// The stream, the topic and the name of the group.
    pub group: CreateConsumerGroupRequest,
    /// The revision that every partition of the topic carries as its
    /// incarnation.
    pub created_revision: u64,
}

impl WireEncode for CreateLinkGroupRequest {
    fn encoded_size(&self) -> usize {
        self.group.encoded_size() + size_of::<u64>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.group.encode(buf);
        buf.put_u64_le(self.created_revision);
    }
}

impl WireDecode for CreateLinkGroupRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (group, group_size) = CreateConsumerGroupRequest::decode(buf)?;
        let created_revision = read_u64_le(buf, group_size)?;
        Ok((
            Self {
                group,
                created_revision,
            },
            group_size + size_of::<u64>(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link_group() -> CreateLinkGroupRequest {
        CreateLinkGroupRequest {
            group: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(2),
                name: WireName::new("grp").unwrap(),
            },
            created_revision: 0x0102_0304_0506_0708,
        }
    }

    #[test]
    fn given_a_link_group_request_when_encoded_should_append_the_revision_after_the_name() {
        let bytes = link_group().to_bytes();

        assert_eq!(
            &bytes[..],
            &[
                1, 4, 1, 0, 0, 0, 1, 4, 2, 0, 0, 0, 3, b'g', b'r', b'p', 8, 7, 6, 5, 4, 3, 2, 1
            ]
        );
        let (decoded, consumed) = CreateLinkGroupRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, link_group());
    }

    #[test]
    fn given_a_link_group_request_when_an_older_server_decodes_it_should_read_the_group_alone() {
        let bytes = link_group().to_bytes();

        let (decoded, _) = CreateConsumerGroupRequest::decode(&bytes).unwrap();

        assert_eq!(decoded, link_group().group);
    }

    #[test]
    fn given_a_link_group_request_without_the_whole_revision_when_decoded_should_fail() {
        let bytes = link_group().to_bytes();
        for end in 0..bytes.len() {
            assert!(
                CreateLinkGroupRequest::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn roundtrip() {
        let req = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(2),
            name: WireName::new("my-group").unwrap(),
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = CreateConsumerGroupRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn roundtrip_named_identifiers() {
        let req = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::named("stream-1").unwrap(),
            topic_id: WireIdentifier::named("topic-1").unwrap(),
            name: WireName::new("consumer-group-1").unwrap(),
        };
        let bytes = req.to_bytes();
        let (decoded, consumed) = CreateConsumerGroupRequest::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, req);
    }

    #[test]
    fn truncated_returns_error() {
        let req = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(2),
            name: WireName::new("grp").unwrap(),
        };
        let bytes = req.to_bytes();
        for i in 0..bytes.len() {
            assert!(
                CreateConsumerGroupRequest::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }

    #[test]
    fn wire_compat_byte_layout() {
        let req = CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(1),
            topic_id: WireIdentifier::numeric(2),
            name: WireName::new("grp").unwrap(),
        };
        let bytes = req.to_bytes();
        // stream_id: [1,4, 1,0,0,0] + topic_id: [1,4, 2,0,0,0] + name: [3, g,r,p]
        assert_eq!(
            &bytes[..],
            &[1, 4, 1, 0, 0, 0, 1, 4, 2, 0, 0, 0, 3, b'g', b'r', b'p']
        );
    }
}
