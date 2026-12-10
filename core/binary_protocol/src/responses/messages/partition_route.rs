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
use crate::primitives::partition_history::PartitionContext;
use bytes::{BufMut, BytesMut};

/// One replica's route to a partition, the reply to `GetPartitionRoute` (105).
///
/// The incarnation and the partition count come from metadata at
/// `metadata_op` or later. The view and its primary come from this replica's
/// copy of the partition group, so another replica can answer a higher view.
///
/// Wire format, exactly 25 bytes, little endian:
/// ```text
/// [incarnation:8][metadata_op:8][view:4][partitions_count:4][primary_replica:1]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionRouteResponse {
    /// Incarnation of the partition, from metadata at `metadata_op` or later.
    pub incarnation: u64,
    /// Metadata op that the answering replica had applied before it read the route.
    pub metadata_op: u64,
    /// View of the partition group on the answering replica.
    pub view: u32,
    /// Number of partitions of the topic, from metadata at `metadata_op` or later.
    pub partitions_count: u32,
    /// Configured replica id of the primary of `view`, as `GetClusterMetadata`
    /// reports it, never a roster position.
    pub primary_replica: u8,
}

impl PartitionRouteResponse {
    /// Wire size in bytes: `incarnation` and `metadata_op`, each a little-endian `u64`, `view`
    /// and `partitions_count`, each a little-endian `u32`, then `primary_replica`.
    pub const ENCODED_SIZE: usize = 2 * size_of::<u64>() + 2 * size_of::<u32>() + size_of::<u8>();

    /// The context a request routed by this reply carries. A route names no
    /// consumer, so it carries owner 0: the partition primary binds a group
    /// request with owner 0 to its installed owner, or refuses it.
    #[must_use]
    pub const fn context(&self) -> PartitionContext {
        PartitionContext {
            incarnation: self.incarnation,
            owner_generation: 0,
            metadata_op: self.metadata_op,
        }
    }
}

impl WireEncode for PartitionRouteResponse {
    fn encoded_size(&self) -> usize {
        Self::ENCODED_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.incarnation);
        buf.put_u64_le(self.metadata_op);
        buf.put_u32_le(self.view);
        buf.put_u32_le(self.partitions_count);
        buf.put_u8(self.primary_replica);
    }
}

impl WireDecode for PartitionRouteResponse {
    /// A reply of any other length comes from a mismatched build, so it fails
    /// instead of yielding a route read from the wrong offsets.
    fn decode_from(buf: &[u8]) -> Result<Self, WireError> {
        let (route, consumed) = Self::decode(buf)?;
        if consumed != buf.len() {
            return Err(WireError::Validation(
                "trailing partition route bytes".into(),
            ));
        }
        Ok(route)
    }

    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        const METADATA_OP: usize = size_of::<u64>();
        const VIEW: usize = METADATA_OP + size_of::<u64>();
        const PARTITIONS_COUNT: usize = VIEW + size_of::<u32>();
        const PRIMARY_REPLICA: usize = PARTITIONS_COUNT + size_of::<u32>();
        let route = Self {
            incarnation: read_u64_le(buf, 0)?,
            metadata_op: read_u64_le(buf, METADATA_OP)?,
            view: read_u32_le(buf, VIEW)?,
            partitions_count: read_u32_le(buf, PARTITIONS_COUNT)?,
            primary_replica: read_u8(buf, PRIMARY_REPLICA)?,
        };
        Ok((route, Self::ENCODED_SIZE))
    }
}

/// Reply to `GetPartitionEpochRoute` (110). Compare incarnation, configuration epoch and view in order.
///
/// Wire format, exactly 33 bytes, little endian:
/// ```text
/// [incarnation:8][configuration_epoch:8][metadata_op:8][view:4][partitions_count:4][primary_replica:1]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionEpochRouteResponse {
    /// Creation revision of the partition at the reported metadata op.
    pub incarnation: u64,
    /// Configuration epoch of the partition group.
    pub configuration_epoch: u64,
    /// Metadata op applied by the replica that supplied this route.
    pub metadata_op: u64,
    /// View of the partition group on the reporting replica.
    pub view: u32,
    /// Number of partitions in the topic at the reported metadata op or later.
    pub partitions_count: u32,
    /// Configured replica id of the primary of `view`, as `GetClusterMetadata`
    /// reports it, never a roster position.
    pub primary_replica: u8,
}

impl PartitionEpochRouteResponse {
    /// Encoded length of the epoch route in bytes.
    pub const ENCODED_SIZE: usize = 3 * size_of::<u64>() + 2 * size_of::<u32>() + size_of::<u8>();

    /// The context a request routed by this reply carries, as
    /// [`PartitionRouteResponse::context`] builds it. The epoch is not part of
    /// it: a retry keeps its frame across a move.
    #[must_use]
    pub const fn context(&self) -> PartitionContext {
        PartitionContext {
            incarnation: self.incarnation,
            owner_generation: 0,
            metadata_op: self.metadata_op,
        }
    }
}

impl From<PartitionRouteResponse> for PartitionEpochRouteResponse {
    fn from(route: PartitionRouteResponse) -> Self {
        Self {
            incarnation: route.incarnation,
            configuration_epoch: 0,
            metadata_op: route.metadata_op,
            view: route.view,
            partitions_count: route.partitions_count,
            primary_replica: route.primary_replica,
        }
    }
}

impl WireEncode for PartitionEpochRouteResponse {
    fn encoded_size(&self) -> usize {
        Self::ENCODED_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.incarnation);
        buf.put_u64_le(self.configuration_epoch);
        buf.put_u64_le(self.metadata_op);
        buf.put_u32_le(self.view);
        buf.put_u32_le(self.partitions_count);
        buf.put_u8(self.primary_replica);
    }
}

impl WireDecode for PartitionEpochRouteResponse {
    /// A reply of any other length comes from a mismatched build, so it fails
    /// instead of yielding a route read from the wrong offsets.
    fn decode_from(buf: &[u8]) -> Result<Self, WireError> {
        let (route, consumed) = Self::decode(buf)?;
        if consumed != buf.len() {
            return Err(WireError::Validation(
                "trailing partition epoch route bytes".into(),
            ));
        }
        Ok(route)
    }

    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        const CONFIGURATION_EPOCH: usize = size_of::<u64>();
        const METADATA_OP: usize = CONFIGURATION_EPOCH + size_of::<u64>();
        const VIEW: usize = METADATA_OP + size_of::<u64>();
        const PARTITIONS_COUNT: usize = VIEW + size_of::<u32>();
        const PRIMARY_REPLICA: usize = PARTITIONS_COUNT + size_of::<u32>();
        let route = Self {
            incarnation: read_u64_le(buf, 0)?,
            configuration_epoch: read_u64_le(buf, CONFIGURATION_EPOCH)?,
            metadata_op: read_u64_le(buf, METADATA_OP)?,
            view: read_u32_le(buf, VIEW)?,
            partitions_count: read_u32_le(buf, PARTITIONS_COUNT)?,
            primary_replica: read_u8(buf, PRIMARY_REPLICA)?,
        };
        Ok((route, Self::ENCODED_SIZE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EPOCH_ROUTE: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
        incarnation: 0x0102_0304_0506_0708,
        configuration_epoch: 0x5152_5354_5556_5758,
        metadata_op: 0x1112_1314_1516_1718,
        view: 0x2122_2324,
        partitions_count: 0x3132_3334,
        primary_replica: 0x41,
    };

    #[test]
    fn given_epoch_route_when_encoded_should_match_the_golden_bytes() {
        let bytes = EPOCH_ROUTE.to_bytes();
        assert_eq!(
            bytes.as_ref(),
            [
                0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, //
                0x58, 0x57, 0x56, 0x55, 0x54, 0x53, 0x52, 0x51, //
                0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11, //
                0x24, 0x23, 0x22, 0x21, //
                0x34, 0x33, 0x32, 0x31, //
                0x41,
            ]
        );
        assert_eq!(bytes.len(), PartitionEpochRouteResponse::ENCODED_SIZE);
        assert_eq!(
            PartitionEpochRouteResponse::decode_from(&bytes).unwrap(),
            EPOCH_ROUTE
        );
    }

    #[test]
    fn given_epoch_route_of_another_length_when_decoded_should_fail() {
        let bytes = EPOCH_ROUTE.to_bytes();
        for length in 0..bytes.len() {
            assert!(
                PartitionEpochRouteResponse::decode_from(&bytes[..length]).is_err(),
                "accepted an epoch route truncated at {length} bytes"
            );
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(PartitionEpochRouteResponse::decode_from(&longer).is_err());
        assert!(
            PartitionRouteResponse::decode_from(&bytes).is_err(),
            "a legacy reader refuses the epoch route"
        );
    }

    #[test]
    fn given_epoch_route_when_taking_its_context_should_match_the_legacy_route() {
        let legacy = PartitionRouteResponse {
            incarnation: EPOCH_ROUTE.incarnation,
            metadata_op: EPOCH_ROUTE.metadata_op,
            view: EPOCH_ROUTE.view,
            partitions_count: EPOCH_ROUTE.partitions_count,
            primary_replica: EPOCH_ROUTE.primary_replica,
        };
        assert_eq!(EPOCH_ROUTE.context(), legacy.context());
    }

    const ROUTE: PartitionRouteResponse = PartitionRouteResponse {
        incarnation: 0x0102_0304_0506_0708,
        metadata_op: 0x1112_1314_1516_1718,
        view: 0x2122_2324,
        partitions_count: 0x3132_3334,
        primary_replica: 0x41,
    };

    #[test]
    fn given_route_when_encoded_should_match_the_golden_bytes() {
        let bytes = ROUTE.to_bytes();
        assert_eq!(
            bytes.as_ref(),
            [
                0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, //
                0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11, //
                0x24, 0x23, 0x22, 0x21, //
                0x34, 0x33, 0x32, 0x31, //
                0x41,
            ]
        );
        assert_eq!(bytes.len(), PartitionRouteResponse::ENCODED_SIZE);
        assert_eq!(PartitionRouteResponse::decode_from(&bytes).unwrap(), ROUTE);
    }

    #[test]
    fn given_route_of_another_length_when_decoded_should_fail() {
        let bytes = ROUTE.to_bytes();
        for length in 0..bytes.len() {
            assert!(
                PartitionRouteResponse::decode_from(&bytes[..length]).is_err(),
                "accepted a route truncated at {length} bytes"
            );
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(PartitionRouteResponse::decode_from(&longer).is_err());
    }

    #[test]
    fn given_route_when_taking_its_context_should_carry_owner_zero() {
        assert_eq!(
            ROUTE.context(),
            PartitionContext {
                incarnation: ROUTE.incarnation,
                owner_generation: 0,
                metadata_op: ROUTE.metadata_op,
            }
        );
    }
}
