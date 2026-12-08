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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u64_le, read_u128_le};
use crate::primitives::cluster::{
    ANY_NODE_SLOT, JOIN_GRANT_VERIFIER_SIZE, WireClusterActionKind, WireNodeEndpoint,
    check_node_id, optional_wire_name_size, put_optional_name, read_optional_name,
};
use crate::primitives::identifier::WireName;
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// `ManageCluster` request: one change of the cluster membership. The
/// metadata primary prepares it as a `ManageClusterResolvedRequest`.
///
/// Wire format:
/// ```text
/// [request_id:16][expected_revision:8][action_kind:1][action]
/// AdmitNode:       [requested_slot:1][endpoint][rack_len:1][rack]
///                  [grant_verifier:32][expires_at_us:8]
/// CancelAdmission: [operation_id:8]
/// ```
///
/// `request_id` names the request across retries, reconnects and logins, and
/// `expected_revision` is the membership revision the caller read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManageClusterRequest {
    pub request_id: u128,
    pub expected_revision: u64,
    pub action: WireClusterAction,
}

/// The change a [`ManageClusterRequest`] asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireClusterAction {
    AdmitNode(WireAdmitNode),
    /// Cancel a pending admission and revoke its grant.
    CancelAdmission {
        operation_id: u64,
    },
}

/// Admit a node that joins as a nonvoting learner.
#[derive(Clone, PartialEq, Eq)]
pub struct WireAdmitNode {
    /// `None` takes the lowest free slot.
    pub requested_slot: Option<u8>,
    pub endpoint: WireNodeEndpoint,
    pub rack: Option<WireName>,
    /// The verifier of the join secret the operator's client minted. The
    /// secret itself never leaves that client and the joining node.
    pub grant_verifier: [u8; JOIN_GRANT_VERIFIER_SIZE],
    /// The prepare timestamp after which the grant binds no disk.
    pub expires_at_us: u64,
}

impl std::fmt::Debug for WireAdmitNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WireAdmitNode")
            .field("requested_slot", &self.requested_slot)
            .field("endpoint", &self.endpoint)
            .field("rack", &self.rack)
            .field("grant_verifier", &"[REDACTED]")
            .field("expires_at_us", &self.expires_at_us)
            .finish()
    }
}

impl WireClusterAction {
    #[must_use]
    pub const fn kind(&self) -> WireClusterActionKind {
        match self {
            Self::AdmitNode(_) => WireClusterActionKind::AdmitNode,
            Self::CancelAdmission { .. } => WireClusterActionKind::CancelAdmission,
        }
    }
}

impl WireAdmitNode {
    fn encoded_size(&self) -> usize {
        1 + self.endpoint.encoded_size()
            + optional_wire_name_size(self.rack.as_ref())
            + JOIN_GRANT_VERIFIER_SIZE
            + 8
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.requested_slot.unwrap_or(ANY_NODE_SLOT));
        self.endpoint.encode(buf);
        put_optional_name(buf, self.rack.as_ref());
        buf.put_slice(&self.grant_verifier);
        buf.put_u64_le(self.expires_at_us);
    }

    fn decode(buf: &[u8], offset: usize) -> Result<(Self, usize), WireError> {
        let requested_slot = match read_u8(buf, offset)? {
            ANY_NODE_SLOT => None,
            slot => Some(check_node_id(slot, offset)?),
        };
        let rest = buf.get(offset + 1..).unwrap_or_default();
        let (endpoint, endpoint_size) = WireNodeEndpoint::decode(rest)?;
        let mut position = offset + 1 + endpoint_size;
        let (rack, rack_size) = read_optional_name(buf, position)?;
        position += rack_size;
        let grant_verifier: [u8; JOIN_GRANT_VERIFIER_SIZE] = buf
            .get(position..position + JOIN_GRANT_VERIFIER_SIZE)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| WireError::UnexpectedEof {
                offset: position,
                need: JOIN_GRANT_VERIFIER_SIZE,
                have: buf.len().saturating_sub(position),
            })?;
        position += JOIN_GRANT_VERIFIER_SIZE;
        let expires_at_us = read_u64_le(buf, position)?;
        Ok((
            Self {
                requested_slot,
                endpoint,
                rack,
                grant_verifier,
                expires_at_us,
            },
            position + 8 - offset,
        ))
    }
}

const HEAD_SIZE: usize = 16 + 8 + 1;

impl WireEncode for ManageClusterRequest {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE
            + match &self.action {
                WireClusterAction::AdmitNode(admit) => admit.encoded_size(),
                WireClusterAction::CancelAdmission { .. } => 8,
            }
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.request_id);
        buf.put_u64_le(self.expected_revision);
        buf.put_u8(self.action.kind().as_u8());
        match &self.action {
            WireClusterAction::AdmitNode(admit) => admit.encode(buf),
            WireClusterAction::CancelAdmission { operation_id } => buf.put_u64_le(*operation_id),
        }
    }
}

impl WireDecode for ManageClusterRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let request_id = read_u128_le(buf, 0)?;
        let expected_revision = read_u64_le(buf, 16)?;
        let code = read_u8(buf, 24)?;
        let kind =
            WireClusterActionKind::from_code(code).map_err(|_| WireError::UnknownDiscriminant {
                type_name: "WireClusterActionKind",
                value: code,
                offset: 24,
            })?;
        let (action, action_size) = match kind {
            WireClusterActionKind::AdmitNode => {
                let (admit, size) = WireAdmitNode::decode(buf, HEAD_SIZE)?;
                (WireClusterAction::AdmitNode(admit), size)
            }
            WireClusterActionKind::CancelAdmission => (
                WireClusterAction::CancelAdmission {
                    operation_id: read_u64_le(buf, HEAD_SIZE)?,
                },
                8,
            ),
        };
        let end = HEAD_SIZE + action_size;
        if end != buf.len() {
            return Err(WireError::Validation(Cow::Owned(format!(
                "{} bytes after a cluster action",
                buf.len().saturating_sub(end)
            ))));
        }
        Ok((
            Self {
                request_id,
                expected_revision,
                action,
            },
            end,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn admit() -> ManageClusterRequest {
        ManageClusterRequest {
            request_id: 0x0102,
            expected_revision: 9,
            action: WireClusterAction::AdmitNode(WireAdmitNode {
                requested_slot: Some(3),
                endpoint: WireNodeEndpoint {
                    name: WireName::new("n3").unwrap(),
                    ip: WireName::new("10.0.0.3").unwrap(),
                    tcp: 1,
                    quic: 2,
                    http: 3,
                    websocket: 4,
                    replica: 5,
                },
                rack: Some(WireName::new("r1").unwrap()),
                grant_verifier: [0xab; JOIN_GRANT_VERIFIER_SIZE],
                expires_at_us: 0x0a0b,
            }),
        }
    }

    fn requests() -> [ManageClusterRequest; 2] {
        [
            admit(),
            ManageClusterRequest {
                request_id: 4,
                expected_revision: 10,
                action: WireClusterAction::CancelAdmission { operation_id: 12 },
            },
        ]
    }

    #[test]
    fn given_an_admission_when_encoding_should_pin_the_bytes() {
        let bytes = admit().to_bytes();
        let mut expected = vec![2, 1];
        expected.extend_from_slice(&[0; 14]);
        expected.extend_from_slice(&[9, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(&[1, 3, 2, b'n', b'3', 8]);
        expected.extend_from_slice(b"10.0.0.3");
        expected.extend_from_slice(&[1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 2, b'r', b'1']);
        expected.extend_from_slice(&[0xab; JOIN_GRANT_VERIFIER_SIZE]);
        expected.extend_from_slice(&[0x0b, 0x0a, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[test]
    fn given_an_admission_when_debugging_should_show_the_fields_but_not_the_verifier() {
        let rendered = format!("{:?}", admit());
        for shown in [
            "WireAdmitNode",
            "requested_slot: Some(3)",
            "\"r1\"",
            "grant_verifier: \"[REDACTED]\"",
            "expires_at_us: 2571",
        ] {
            assert!(rendered.contains(shown), "{shown} missing from {rendered}");
        }
        assert!(!rendered.contains("171"), "{rendered}");
    }

    #[test]
    fn given_each_action_when_round_tripping_should_keep_it() {
        for request in requests() {
            let bytes = request.to_bytes();
            assert_eq!(bytes.len(), request.encoded_size());
            assert_eq!(
                ManageClusterRequest::decode(&bytes).unwrap(),
                (request, bytes.len())
            );
        }
    }

    #[test]
    fn given_a_truncated_or_padded_action_when_decoding_should_refuse() {
        for request in requests() {
            let mut bytes = request.to_bytes().to_vec();
            for length in 0..bytes.len() {
                assert!(
                    ManageClusterRequest::decode(&bytes[..length]).is_err(),
                    "{request:?} cut at {length}"
                );
            }
            bytes.push(0);
            assert!(ManageClusterRequest::decode(&bytes).is_err());
        }
    }

    #[test]
    fn given_an_unknown_action_or_a_slot_of_32_when_decoding_should_refuse() {
        let mut bytes = admit().to_bytes().to_vec();
        bytes[24] = 3;
        assert!(ManageClusterRequest::decode(&bytes).is_err());
        let mut bytes = admit().to_bytes().to_vec();
        bytes[25] = 32;
        assert!(ManageClusterRequest::decode(&bytes).is_err());
        let mut any = admit();
        if let WireClusterAction::AdmitNode(admit) = &mut any.action {
            admit.requested_slot = None;
        }
        let bytes = any.to_bytes();
        assert_eq!(bytes[25], ANY_NODE_SLOT);
        assert_eq!(ManageClusterRequest::decode(&bytes).unwrap().0, any);
    }
}
