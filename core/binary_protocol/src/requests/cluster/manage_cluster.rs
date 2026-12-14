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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u32_le, read_u64_le, read_u128_le};
use crate::primitives::cluster::{
    ANY_NODE_SLOT, CLUSTER_NODE_SLOTS, JOIN_GRANT_VERIFIER_SIZE, WireClusterActionKind,
    WireNodeEndpoint, check_node_id, optional_wire_name_size, put_optional_name,
    read_optional_name,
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
/// MovePartition:   [stream_id:4][topic_id:4][partition_id:4][target_count:1]
///                  [target_nodes:target_count][primary_node:1]
/// EvacuateNode:      [node:1]
/// RedistributeNodes: [node_count:1][nodes:node_count]
/// ReplaceNode:       [node:1][spare:1]
/// MaintainNode:      [node:1]
/// PromoteMetadataVoters: [count:1][nodes:count][primary_node:1]
/// RemoveMetadataVoter:   [node:1][primary_node:1]
/// ```
///
/// `request_id` names the request across retries, reconnects and logins, and
/// `expected_revision` is the membership revision the caller read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManageClusterRequest {
    /// Nonzero random identity that the client keeps across retries, reconnects and logins.
    pub request_id: u128,
    /// Membership revision that the caller read. A new request against a stale revision is
    /// refused.
    pub expected_revision: u64,
    /// The change to make.
    pub action: WireClusterAction,
}

/// The change a [`ManageClusterRequest`] asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireClusterAction {
    /// Kind 1: admit a new node.
    AdmitNode(WireAdmitNode),
    /// Cancel a pending admission and revoke its grant.
    CancelAdmission {
        /// Id of the admission operation to cancel.
        operation_id: u64,
    },
    /// Install a new ordered voter set for one partition.
    MovePartition(WireMovePartition),
    /// Move partition copies off a node.
    EvacuateNode {
        /// Slot of the node the operation acts on.
        node: u8,
    },
    /// Redistribute partition copies across the named nodes.
    RedistributeNodes {
        /// Node slots participating in the redistribution.
        nodes: Vec<u8>,
    },
    /// Each copy keeps its member position.
    ReplaceNode {
        /// Slot of the node the operation acts on.
        node: u8,
        /// Spare node that takes over the copies.
        spare: u8,
    },
    /// Prepare a node for a maintenance window.
    MaintainNode {
        /// Slot of the node the operation acts on.
        node: u8,
    },
    /// Promote bound learners to voters in the metadata group.
    PromoteMetadataVoters(WirePromoteMetadataVoters),
    /// Remove one voter from the metadata group.
    RemoveMetadataVoter {
        /// Slot of the node the operation acts on.
        node: u8,
        /// The voter that leads the new configuration.
        primary_node: u8,
    },
    /// Begin activating a release behavior level.
    ActivateRelease {
        /// Currently active behavior level.
        source_level: u32,
        /// Behavior level requested for the frozen inventory.
        target_level: u32,
    },
}

/// Admit a node that joins as a nonvoting learner.
#[derive(Clone, PartialEq, Eq)]
pub struct WireAdmitNode {
    /// `None` takes the lowest free slot.
    pub requested_slot: Option<u8>,
    /// Addresses of the joining node. The server requires a literal `ip` other than the
    /// unspecified address and a nonzero `replica` port.
    pub endpoint: WireNodeEndpoint,
    /// Rack of the node, `None` for no rack. A zero length byte on the wire.
    pub rack: Option<WireName>,
    /// The verifier of the join secret the operator's client minted. The
    /// secret itself never leaves that client and the joining node.
    pub grant_verifier: [u8; JOIN_GRANT_VERIFIER_SIZE],
    /// The prepare timestamp after which the grant binds no disk.
    pub expires_at_us: u64,
}

/// Move the consensus group of one partition to another ordered voter set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireMovePartition {
    /// Stream containing the partition.
    pub stream_id: u32,
    /// Topic containing the partition.
    pub topic_id: u32,
    /// Partition whose voter set changes.
    pub partition_id: u32,
    /// The new voters in member order, as many as the partition has now.
    pub target_nodes: Vec<u8>,
    /// The voter that leads the new configuration, one of `target_nodes`.
    pub primary_node: u8,
}

/// Bound learners that join the metadata group's voters, in the order they
/// take member slots after the current voters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WirePromoteMetadataVoters {
    /// Learner slots in the order they join the voters.
    pub nodes: Vec<u8>,
    /// The voter that leads the new configuration.
    pub primary_node: u8,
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
    /// Wire kind code of the action.
    #[must_use]
    pub const fn kind(&self) -> WireClusterActionKind {
        match self {
            Self::AdmitNode(_) => WireClusterActionKind::AdmitNode,
            Self::CancelAdmission { .. } => WireClusterActionKind::CancelAdmission,
            Self::MovePartition(_) => WireClusterActionKind::MovePartition,
            Self::EvacuateNode { .. } => WireClusterActionKind::EvacuateNode,
            Self::RedistributeNodes { .. } => WireClusterActionKind::RedistributeNodes,
            Self::ReplaceNode { .. } => WireClusterActionKind::ReplaceNode,
            Self::MaintainNode { .. } => WireClusterActionKind::MaintainNode,
            Self::PromoteMetadataVoters(_) => WireClusterActionKind::PromoteMetadataVoters,
            Self::RemoveMetadataVoter { .. } => WireClusterActionKind::RemoveMetadataVoter,
            Self::ActivateRelease { .. } => WireClusterActionKind::ActivateRelease,
        }
    }
}

/// `[node_count:1][nodes:node_count]`, 1 to [`CLUSTER_NODE_SLOTS`] node ids.
fn decode_nodes(buf: &[u8], offset: usize) -> Result<(Vec<u8>, usize), WireError> {
    let count = read_u8(buf, offset)?;
    if count == 0 || count > CLUSTER_NODE_SLOTS {
        return Err(WireError::Validation(Cow::Owned(format!(
            "cluster action names {count} nodes, not 1 to {CLUSTER_NODE_SLOTS}"
        ))));
    }
    let nodes_at = offset + 1;
    let nodes = buf
        .get(nodes_at..nodes_at + usize::from(count))
        .ok_or_else(|| WireError::UnexpectedEof {
            offset: nodes_at,
            need: usize::from(count),
            have: buf.len().saturating_sub(nodes_at),
        })?;
    let nodes = nodes
        .iter()
        .zip(nodes_at..)
        .map(|(node, at)| check_node_id(*node, at))
        .collect::<Result<Vec<u8>, WireError>>()?;
    Ok((nodes, 1 + usize::from(count)))
}

fn put_nodes(buf: &mut BytesMut, nodes: &[u8]) {
    // A longer list writes a count that decoding refuses.
    buf.put_u8(u8::try_from(nodes.len()).unwrap_or(u8::MAX));
    buf.put_slice(nodes);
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

impl WireMovePartition {
    const FIXED_SIZE: usize = 4 + 4 + 4 + 1 + 1;

    const fn encoded_size(&self) -> usize {
        Self::FIXED_SIZE + self.target_nodes.len()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.stream_id);
        buf.put_u32_le(self.topic_id);
        buf.put_u32_le(self.partition_id);
        put_nodes(buf, &self.target_nodes);
        buf.put_u8(self.primary_node);
    }

    fn decode(buf: &[u8], offset: usize) -> Result<(Self, usize), WireError> {
        let stream_id = read_u32_le(buf, offset)?;
        let topic_id = read_u32_le(buf, offset + 4)?;
        let partition_id = read_u32_le(buf, offset + 8)?;
        let (target_nodes, nodes_size) = decode_nodes(buf, offset + 12)?;
        let primary_at = offset + 12 + nodes_size;
        let primary_node = check_node_id(read_u8(buf, primary_at)?, primary_at)?;
        Ok((
            Self {
                stream_id,
                topic_id,
                partition_id,
                target_nodes,
                primary_node,
            },
            primary_at + 1 - offset,
        ))
    }
}

impl WirePromoteMetadataVoters {
    const fn encoded_size(&self) -> usize {
        1 + self.nodes.len() + 1
    }

    fn encode(&self, buf: &mut BytesMut) {
        put_nodes(buf, &self.nodes);
        buf.put_u8(self.primary_node);
    }

    fn decode(buf: &[u8], offset: usize) -> Result<(Self, usize), WireError> {
        let (nodes, nodes_size) = decode_nodes(buf, offset)?;
        let primary_at = offset + nodes_size;
        let primary_node = check_node_id(read_u8(buf, primary_at)?, primary_at)?;
        Ok((
            Self {
                nodes,
                primary_node,
            },
            primary_at + 1 - offset,
        ))
    }
}

const HEAD_SIZE: usize = 16 + 8 + 1;

impl WireEncode for ManageClusterRequest {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE
            + match &self.action {
                WireClusterAction::AdmitNode(admit) => admit.encoded_size(),
                WireClusterAction::CancelAdmission { .. }
                | WireClusterAction::ActivateRelease { .. } => 8,
                WireClusterAction::MovePartition(movement) => movement.encoded_size(),
                WireClusterAction::EvacuateNode { .. } | WireClusterAction::MaintainNode { .. } => {
                    1
                }
                WireClusterAction::RedistributeNodes { nodes } => 1 + nodes.len(),
                WireClusterAction::ReplaceNode { .. }
                | WireClusterAction::RemoveMetadataVoter { .. } => 2,
                WireClusterAction::PromoteMetadataVoters(promotion) => promotion.encoded_size(),
            }
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.request_id);
        buf.put_u64_le(self.expected_revision);
        buf.put_u8(self.action.kind().as_u8());
        match &self.action {
            WireClusterAction::AdmitNode(admit) => admit.encode(buf),
            WireClusterAction::CancelAdmission { operation_id } => buf.put_u64_le(*operation_id),
            WireClusterAction::MovePartition(movement) => movement.encode(buf),
            WireClusterAction::EvacuateNode { node } | WireClusterAction::MaintainNode { node } => {
                buf.put_u8(*node);
            }
            WireClusterAction::RedistributeNodes { nodes } => put_nodes(buf, nodes),
            WireClusterAction::ReplaceNode { node, spare } => {
                buf.put_u8(*node);
                buf.put_u8(*spare);
            }
            WireClusterAction::PromoteMetadataVoters(promotion) => promotion.encode(buf),
            WireClusterAction::RemoveMetadataVoter { node, primary_node } => {
                buf.put_u8(*node);
                buf.put_u8(*primary_node);
            }
            WireClusterAction::ActivateRelease {
                source_level,
                target_level,
            } => {
                buf.put_u32_le(*source_level);
                buf.put_u32_le(*target_level);
            }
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
            WireClusterActionKind::MovePartition => {
                let (movement, size) = WireMovePartition::decode(buf, HEAD_SIZE)?;
                (WireClusterAction::MovePartition(movement), size)
            }
            WireClusterActionKind::EvacuateNode => (
                WireClusterAction::EvacuateNode {
                    node: check_node_id(read_u8(buf, HEAD_SIZE)?, HEAD_SIZE)?,
                },
                1,
            ),
            WireClusterActionKind::RedistributeNodes => {
                let (nodes, size) = decode_nodes(buf, HEAD_SIZE)?;
                (WireClusterAction::RedistributeNodes { nodes }, size)
            }
            WireClusterActionKind::ReplaceNode => (
                WireClusterAction::ReplaceNode {
                    node: check_node_id(read_u8(buf, HEAD_SIZE)?, HEAD_SIZE)?,
                    spare: check_node_id(read_u8(buf, HEAD_SIZE + 1)?, HEAD_SIZE + 1)?,
                },
                2,
            ),
            WireClusterActionKind::MaintainNode => (
                WireClusterAction::MaintainNode {
                    node: check_node_id(read_u8(buf, HEAD_SIZE)?, HEAD_SIZE)?,
                },
                1,
            ),
            WireClusterActionKind::PromoteMetadataVoters => {
                let (promotion, size) = WirePromoteMetadataVoters::decode(buf, HEAD_SIZE)?;
                (WireClusterAction::PromoteMetadataVoters(promotion), size)
            }
            WireClusterActionKind::RemoveMetadataVoter => (
                WireClusterAction::RemoveMetadataVoter {
                    node: check_node_id(read_u8(buf, HEAD_SIZE)?, HEAD_SIZE)?,
                    primary_node: check_node_id(read_u8(buf, HEAD_SIZE + 1)?, HEAD_SIZE + 1)?,
                },
                2,
            ),
            WireClusterActionKind::ActivateRelease => (
                WireClusterAction::ActivateRelease {
                    source_level: read_u32_le(buf, HEAD_SIZE)?,
                    target_level: read_u32_le(buf, HEAD_SIZE + 4)?,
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

    fn movement() -> WireClusterAction {
        WireClusterAction::MovePartition(WireMovePartition {
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            target_nodes: vec![4, 0, 31],
            primary_node: 31,
        })
    }

    fn promotion() -> WireClusterAction {
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![7, 31],
            primary_node: 0,
        })
    }

    const fn removal() -> WireClusterAction {
        WireClusterAction::RemoveMetadataVoter {
            node: 7,
            primary_node: 31,
        }
    }

    fn placement(action: WireClusterAction) -> ManageClusterRequest {
        ManageClusterRequest {
            request_id: 6,
            expected_revision: 12,
            action,
        }
    }

    fn requests() -> [ManageClusterRequest; 10] {
        [
            admit(),
            ManageClusterRequest {
                request_id: 4,
                expected_revision: 10,
                action: WireClusterAction::CancelAdmission { operation_id: 12 },
            },
            placement(movement()),
            placement(promotion()),
            placement(removal()),
            placement(WireClusterAction::EvacuateNode { node: 2 }),
            placement(WireClusterAction::RedistributeNodes { nodes: vec![3, 31] }),
            placement(WireClusterAction::ReplaceNode { node: 1, spare: 4 }),
            placement(WireClusterAction::MaintainNode { node: 0 }),
            placement(WireClusterAction::ActivateRelease {
                source_level: 1,
                target_level: 2,
            }),
        ]
    }

    #[test]
    fn given_a_release_activation_when_encoding_should_preserve_the_original_request_and_revision()
    {
        let encoded = requests()[9].to_bytes();
        let mut expected = vec![6];
        expected.extend_from_slice(&[0; 15]);
        expected.extend_from_slice(&[12, 0, 0, 0, 0, 0, 0, 0, 18, 1, 0, 0, 0, 2, 0, 0, 0]);
        assert_eq!(&encoded[..], expected);
    }

    #[test]
    fn given_each_placement_action_when_encoding_should_pin_the_bytes() {
        let mut head = vec![6];
        head.extend_from_slice(&[0; 15]);
        head.extend_from_slice(&[12, 0, 0, 0, 0, 0, 0, 0]);
        for (action, body) in [
            (
                movement(),
                vec![3, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 3, 4, 0, 31, 31],
            ),
            (promotion(), vec![16, 2, 7, 31, 0]),
            (removal(), vec![17, 7, 31]),
            (WireClusterAction::EvacuateNode { node: 2 }, vec![8, 2]),
            (
                WireClusterAction::RedistributeNodes { nodes: vec![3, 31] },
                vec![9, 2, 3, 31],
            ),
            (
                WireClusterAction::ReplaceNode { node: 1, spare: 4 },
                vec![10, 1, 4],
            ),
            (WireClusterAction::MaintainNode { node: 0 }, vec![11, 0]),
        ] {
            let expected = [&head[..], &body[..]].concat();
            assert_eq!(&placement(action).to_bytes()[..], &expected[..]);
        }
    }

    #[test]
    fn given_a_malformed_placement_action_when_decoding_should_refuse() {
        let mut malformed = Vec::new();
        for (action, count_at) in [
            (movement(), HEAD_SIZE + 12),
            (promotion(), HEAD_SIZE),
            (
                WireClusterAction::RedistributeNodes { nodes: vec![3] },
                HEAD_SIZE,
            ),
        ] {
            let bytes = placement(action).to_bytes().to_vec();
            let (front, rest) = bytes.split_at(count_at);
            let after = &rest[1 + usize::from(rest[0])..];
            let oversized: Vec<u8> = (0..=CLUSTER_NODE_SLOTS).collect();
            malformed.push([front, &[0], after].concat());
            malformed.push([front, &[CLUSTER_NODE_SLOTS + 1], &oversized, after].concat());
            let mut node_of_32 = bytes.clone();
            node_of_32[count_at + 1] = CLUSTER_NODE_SLOTS;
            malformed.push(node_of_32);
        }
        for action in [movement(), promotion(), removal()] {
            let mut primary_of_32 = placement(action).to_bytes().to_vec();
            let last = primary_of_32.len() - 1;
            primary_of_32[last] = CLUSTER_NODE_SLOTS;
            malformed.push(primary_of_32);
        }
        for (action, node_at) in [
            (removal(), HEAD_SIZE),
            (WireClusterAction::EvacuateNode { node: 2 }, HEAD_SIZE),
            (
                WireClusterAction::ReplaceNode { node: 1, spare: 4 },
                HEAD_SIZE + 1,
            ),
            (WireClusterAction::MaintainNode { node: 0 }, HEAD_SIZE),
        ] {
            let mut node_of_32 = placement(action).to_bytes().to_vec();
            node_of_32[node_at] = CLUSTER_NODE_SLOTS;
            malformed.push(node_of_32);
        }
        for bytes in malformed {
            assert!(ManageClusterRequest::decode(&bytes).is_err(), "{bytes:?}");
        }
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
        for unknown in [4, 7, 12] {
            let mut unknown_action = admit().to_bytes().to_vec();
            unknown_action[24] = unknown;
            assert!(ManageClusterRequest::decode(&unknown_action).is_err());
        }
        let mut slot_32 = admit().to_bytes().to_vec();
        slot_32[25] = 32;
        assert!(ManageClusterRequest::decode(&slot_32).is_err());
        let mut any = admit();
        if let WireClusterAction::AdmitNode(admit) = &mut any.action {
            admit.requested_slot = None;
        }
        let any_slot = any.to_bytes();
        assert_eq!(any_slot[25], ANY_NODE_SLOT);
        assert_eq!(ManageClusterRequest::decode(&any_slot).unwrap().0, any);
    }
}
