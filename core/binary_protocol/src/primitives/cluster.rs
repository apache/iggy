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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u16_le, read_u32_le, read_u64_le};
use crate::primitives::identifier::WireName;
use crate::primitives::metadata_changes::{read_wire_name, wire_code_enum};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// Node ids of a cluster are below this bound.
pub const CLUSTER_NODE_SLOTS: u8 = 32;
const _: () = assert!(CLUSTER_NODE_SLOTS <= 32);
/// The `requested_slot` of an admission that takes the lowest free slot.
pub const ANY_NODE_SLOT: u8 = u8::MAX;
/// Length of a join grant verifier, and of the secret it verifies.
pub const JOIN_GRANT_VERIFIER_SIZE: usize = 32;
/// `answer_age_us` of a node with no answer in the observed view.
pub const NO_ANSWER_AGE: u64 = u64::MAX;

wire_code_enum! {
    /// The membership a node is meant to have.
    WireMemberIntent {
        Voter = 1,
        Learner = 2,
    }
}

wire_code_enum! {
    /// The membership the metadata group committed for a node.
    WireCommittedRole {
        None = 0,
        Voter = 1,
        Learner = 2,
    }
}

wire_code_enum! {
    /// Whether the observer heard from a node in its current view.
    WireReachability {
        Unknown = 0,
        Reachable = 1,
        Unreachable = 2,
    }
}

wire_code_enum! {
    /// The metadata role of the node that made an observation.
    WireObserverRole {
        Unknown = 0,
        Primary = 1,
        Backup = 2,
        Learner = 3,
    }
}

wire_code_enum! {
    /// What a cluster operation does.
    WireClusterOperationKind {
        Admission = 1,
    }
}

wire_code_enum! {
    /// Where a cluster operation stands.
    WireClusterOperationState {
        /// Admitted, waiting for the joining node to bind its disk.
        Pending = 1,
        Bound = 2,
        Cancelled = 3,
        /// The grant expired before the joining node bound its disk.
        Expired = 4,
    }
}

wire_code_enum! {
    /// The first thing an operation waits for.
    WireClusterBlocker {
        None = 0,
        /// The joining node has not presented its grant yet.
        AwaitingJoiner = 1,
        /// The grant expired, only a cancellation ends the operation.
        Expired = 2,
    }
}

wire_code_enum! {
    /// The action of a `ManageCluster` request.
    WireClusterActionKind {
        AdmitNode = 1,
        CancelAdmission = 2,
    }
}

/// The addresses of a cluster node. A port of 0 is not served.
///
/// Wire format:
/// `[name:WireName][ip:WireName][tcp:2][quic:2][http:2][websocket:2][replica:2]`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireNodeEndpoint {
    pub name: WireName,
    /// The replica plane address, a literal IP.
    pub ip: WireName,
    pub tcp: u16,
    pub quic: u16,
    pub http: u16,
    pub websocket: u16,
    pub replica: u16,
}

const ENDPOINT_PORTS_SIZE: usize = 5 * 2;

impl WireEncode for WireNodeEndpoint {
    fn encoded_size(&self) -> usize {
        self.name.encoded_size() + self.ip.encoded_size() + ENDPOINT_PORTS_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.name.encode(buf);
        self.ip.encode(buf);
        buf.put_u16_le(self.tcp);
        buf.put_u16_le(self.quic);
        buf.put_u16_le(self.http);
        buf.put_u16_le(self.websocket);
        buf.put_u16_le(self.replica);
    }
}

impl WireDecode for WireNodeEndpoint {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (name, name_size) = WireName::decode(buf)?;
        let (ip, ip_size) = read_wire_name(buf, name_size)?;
        let ports = name_size + ip_size;
        Ok((
            Self {
                name,
                ip,
                tcp: read_u16_le(buf, ports)?,
                quic: read_u16_le(buf, ports + 2)?,
                http: read_u16_le(buf, ports + 4)?,
                websocket: read_u16_le(buf, ports + 6)?,
                replica: read_u16_le(buf, ports + 8)?,
            },
            ports + ENDPOINT_PORTS_SIZE,
        ))
    }
}

/// Who made the observations of a reply, in which view, and when.
///
/// Wire format:
/// `[metadata_view:4][configuration_epoch:8][observer:1][observer_role:1][served_at_us:8]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireClusterObservation {
    pub metadata_view: u32,
    pub configuration_epoch: u64,
    pub observer: u8,
    pub observer_role: WireObserverRole,
    /// Realtime of the observer, for display only.
    pub served_at_us: u64,
}

pub const CLUSTER_OBSERVATION_SIZE: usize = 4 + 8 + 1 + 1 + 8;

impl WireEncode for WireClusterObservation {
    fn encoded_size(&self) -> usize {
        CLUSTER_OBSERVATION_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.metadata_view);
        buf.put_u64_le(self.configuration_epoch);
        buf.put_u8(self.observer);
        buf.put_u8(self.observer_role.as_u8());
        buf.put_u64_le(self.served_at_us);
    }
}

impl WireDecode for WireClusterObservation {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((
            Self {
                metadata_view: read_u32_le(buf, 0)?,
                configuration_epoch: read_u64_le(buf, 4)?,
                observer: check_node_id(read_u8(buf, 12)?, 12)?,
                observer_role: WireObserverRole::from_code(read_u8(buf, 13)?)?,
                served_at_us: read_u64_le(buf, 14)?,
            },
            CLUSTER_OBSERVATION_SIZE,
        ))
    }
}

/// `[len:u8][name]`, with a length of 0 for no name.
pub(crate) fn optional_wire_name_size(name: Option<&WireName>) -> usize {
    name.map_or(1, WireEncode::encoded_size)
}

pub(crate) fn put_optional_name(buf: &mut BytesMut, name: Option<&WireName>) {
    match name {
        None => buf.put_u8(0),
        Some(name) => name.encode(buf),
    }
}

pub(crate) fn read_optional_name(
    buf: &[u8],
    offset: usize,
) -> Result<(Option<WireName>, usize), WireError> {
    if read_u8(buf, offset)? == 0 {
        return Ok((None, 1));
    }
    let (name, consumed) = read_wire_name(buf, offset)?;
    Ok((Some(name), consumed))
}

/// Refuses a node id at or above [`CLUSTER_NODE_SLOTS`].
pub(crate) fn check_node_id(node_id: u8, offset: usize) -> Result<u8, WireError> {
    if node_id >= CLUSTER_NODE_SLOTS {
        return Err(WireError::Validation(Cow::Owned(format!(
            "node id {node_id} at offset {offset} is not below {CLUSTER_NODE_SLOTS}"
        ))));
    }
    Ok(node_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint() -> WireNodeEndpoint {
        WireNodeEndpoint {
            name: WireName::new("n3").unwrap(),
            ip: WireName::new("10.0.0.3").unwrap(),
            tcp: 8090,
            quic: 0,
            http: 3000,
            websocket: 0,
            replica: 8091,
        }
    }

    #[test]
    fn given_an_endpoint_when_encoding_should_pin_the_bytes() {
        let bytes = endpoint().to_bytes();
        let mut expected = vec![2, b'n', b'3', 8];
        expected.extend_from_slice(b"10.0.0.3");
        expected.extend_from_slice(&[0x9a, 0x1f, 0, 0, 0xb8, 0x0b, 0, 0, 0x9b, 0x1f]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            WireNodeEndpoint::decode(&bytes).unwrap(),
            (endpoint(), expected.len())
        );
    }

    #[test]
    fn given_a_truncated_endpoint_when_decoding_should_refuse() {
        let bytes = endpoint().to_bytes();
        for length in 0..bytes.len() {
            assert!(WireNodeEndpoint::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn given_unknown_codes_when_decoding_the_enums_should_refuse() {
        assert!(WireMemberIntent::from_code(0).is_err());
        assert!(WireCommittedRole::from_code(3).is_err());
        assert!(WireReachability::from_code(3).is_err());
        assert_eq!(
            WireObserverRole::from_code(3).expect("learner role"),
            WireObserverRole::Learner
        );
        assert!(WireObserverRole::from_code(4).is_err());
        assert!(WireClusterOperationKind::from_code(0).is_err());
        assert!(WireClusterOperationState::from_code(5).is_err());
        assert!(WireClusterBlocker::from_code(3).is_err());
        assert!(WireClusterActionKind::from_code(3).is_err());
    }

    #[test]
    fn given_an_observation_when_encoding_should_pin_the_bytes() {
        let observation = WireClusterObservation {
            metadata_view: 2,
            configuration_epoch: 3,
            observer: 1,
            observer_role: WireObserverRole::Primary,
            served_at_us: 4,
        };
        let bytes = observation.to_bytes();
        let mut expected = vec![2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 1, 4];
        expected.extend_from_slice(&[0; 7]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            WireClusterObservation::decode(&bytes).unwrap(),
            (observation, CLUSTER_OBSERVATION_SIZE)
        );
        for length in 0..bytes.len() {
            assert!(WireClusterObservation::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn given_a_node_id_of_32_when_checking_should_refuse() {
        assert_eq!(check_node_id(31, 0).unwrap(), 31);
        assert!(check_node_id(CLUSTER_NODE_SLOTS, 0).is_err());
    }
}
