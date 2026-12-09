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

use bytes::{BufMut, BytesMut};
use serde::{Deserialize, Serialize};

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_u64_le, read_u128_le};

/// Captured before an operation is sent. Retries and delayed offset writes retain
/// this value; discovering a newer incarnation or owner does not authorize old work.
///
/// A poll reply carries the context that served it in its body
/// (`PollMessagesResponseHeader::context`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionContext {
    /// Metadata creation revision of the partition. It changes when the numeric
    /// partition ID is reused, so offsets and retry results never cross incarnations.
    pub incarnation: u64,
    /// Installed consumer-group owner generation; zero for operations without a group.
    pub owner_generation: u64,
    /// Applied metadata frontier, sent as the request's `minimum_metadata_op`.
    pub metadata_op: u64,
}

impl PartitionContext {
    /// Wire size in bytes: `incarnation`, `owner_generation` and `metadata_op`, each a
    /// little-endian `u64`.
    pub const ENCODED_SIZE: usize = 3 * size_of::<u64>();

    /// The wire bytes: the three fields as little-endian `u64`, in declaration order.
    #[must_use]
    pub fn to_le_bytes(self) -> [u8; Self::ENCODED_SIZE] {
        let mut bytes = [0; Self::ENCODED_SIZE];
        bytes[..8].copy_from_slice(&self.incarnation.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.owner_generation.to_le_bytes());
        bytes[16..].copy_from_slice(&self.metadata_op.to_le_bytes());
        bytes
    }

    /// Copies the context into the request header fields `partition_incarnation`,
    /// `owner_generation` and `minimum_metadata_op`.
    pub const fn stamp(self, header: &mut crate::RequestHeader) {
        header.partition_incarnation = self.incarnation;
        header.owner_generation = self.owner_generation;
        header.minimum_metadata_op = self.metadata_op;
    }

    /// `None` for the zero context. It names no history, so it counts as no context.
    #[must_use]
    pub fn non_zero(self) -> Option<Self> {
        (self != Self::default()).then_some(self)
    }
}

impl WireEncode for PartitionContext {
    fn encoded_size(&self) -> usize {
        Self::ENCODED_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_slice(&self.to_le_bytes());
    }
}

impl WireDecode for PartitionContext {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((
            Self {
                incarnation: read_u64_le(buf, 0)?,
                owner_generation: read_u64_le(buf, size_of::<u64>())?,
                metadata_op: read_u64_le(buf, 2 * size_of::<u64>())?,
            },
            Self::ENCODED_SIZE,
        ))
    }
}

/// Exact offset authority installed by a partition log.
///
/// Zero client and session together install an unowned fence without discarding its generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupOwner {
    /// Consensus client id of the owner. Zero, with a zero `session`, for no owner.
    pub client_id: u128,
    /// Session epoch of the owner, the commit op of its `Register`. Zero, with a zero `client_id`,
    /// for no owner.
    pub session: u64,
    /// The metadata op that decided this owner, so it changes only when this
    /// partition's assignment changes. A recreated group restarts its own
    /// counter but never an op, so its owners cannot match a deleted group's.
    pub generation: u64,
}

impl ConsumerGroupOwner {
    /// Whether the fence names no owner: zero client and zero session.
    #[must_use]
    pub const fn is_unassigned(self) -> bool {
        self.client_id == 0 && self.session == 0
    }
}

impl WireEncode for ConsumerGroupOwner {
    fn encoded_size(&self) -> usize {
        size_of::<u128>() + 2 * size_of::<u64>()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.client_id);
        buf.put_u64_le(self.session);
        buf.put_u64_le(self.generation);
    }
}

impl WireDecode for ConsumerGroupOwner {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let owner = Self {
            client_id: read_u128_le(buf, 0)?,
            session: read_u64_le(buf, size_of::<u128>())?,
            generation: read_u64_le(buf, size_of::<u128>() + size_of::<u64>())?,
        };
        if (owner.client_id == 0) != (owner.session == 0) {
            return Err(WireError::Validation(
                "incomplete consumer owner identity".into(),
            ));
        }
        Ok((owner, owner.encoded_size()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RequestHeader;

    const CONTEXT: PartitionContext = PartitionContext {
        incarnation: 0x0102_0304_0506_0708,
        owner_generation: 9,
        metadata_op: 10,
    };

    #[test]
    fn given_a_context_when_stamping_a_request_should_write_its_three_fields() {
        let mut header = RequestHeader::default();

        CONTEXT.stamp(&mut header);

        assert_eq!(
            (
                header.partition_incarnation,
                header.owner_generation,
                header.minimum_metadata_op
            ),
            (0x0102_0304_0506_0708, 9, 10)
        );
    }

    #[test]
    fn given_one_nonzero_field_when_checking_a_context_should_keep_it() {
        assert_eq!(PartitionContext::default().non_zero(), None);
        for context in [
            PartitionContext {
                incarnation: 1,
                ..PartitionContext::default()
            },
            PartitionContext {
                owner_generation: 1,
                ..PartitionContext::default()
            },
            PartitionContext {
                metadata_op: 1,
                ..PartitionContext::default()
            },
        ] {
            assert_eq!(context.non_zero(), Some(context));
        }
    }

    #[test]
    fn given_a_context_when_encoding_should_write_three_little_endian_words() {
        let bytes = CONTEXT.to_bytes();

        assert_eq!(CONTEXT.encoded_size(), 24);
        assert_eq!(
            bytes[..],
            [
                8, 7, 6, 5, 4, 3, 2, 1, 9, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0
            ]
        );
        assert_eq!(PartitionContext::decode(&bytes), Ok((CONTEXT, 24)));
    }

    #[test]
    fn given_owner_identities_when_checking_should_be_unassigned_only_with_both_zero() {
        for (client_id, session, unassigned) in
            [(0, 0, true), (1, 0, false), (0, 1, false), (1, 1, false)]
        {
            let owner = ConsumerGroupOwner {
                client_id,
                session,
                generation: 5,
            };
            assert_eq!(
                owner.is_unassigned(),
                unassigned,
                "client {client_id} session {session}"
            );
        }
    }
}
