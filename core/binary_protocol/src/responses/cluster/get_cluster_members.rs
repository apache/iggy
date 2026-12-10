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
    CLUSTER_OBSERVATION_SIZE, WireClusterObservation, WireCommittedRole, WireMemberIntent,
    WireNodeEndpoint, WireReachability, check_node_id, optional_wire_name_size, put_optional_name,
    read_optional_name,
};
use crate::primitives::identifier::WireName;
use crate::primitives::metadata_changes::{put_flag, read_flag};
use crate::responses::page::PageResponse;
use bytes::{BufMut, BytesMut};

/// `GetClusterMembers` response: who observed the cluster and when, then one
/// page of its nodes.
///
/// Wire format:
/// ```text
/// [cluster_id:16][revision:8][observation][active_operation:8]
/// [page of ClusterMemberResponse]
/// ```
///
/// `revision` is the expected revision of the next `ManageCluster` request.
/// `active_operation` is 0 without an operation in progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterMembersResponse {
    /// Id of the cluster. A join grant verifier is derived from it.
    pub cluster_id: u128,
    /// Expected revision of the next `ManageCluster` request.
    pub revision: u64,
    /// Who observed the nodes, in which metadata view, and when.
    pub observation: WireClusterObservation,
    /// Id of the cluster operation in progress, 0 without one.
    pub active_operation: u64,
    /// One page of the nodes, in node id order.
    pub members: PageResponse<ClusterMemberResponse>,
}

/// One node: what it is meant to be, what the metadata group committed, and
/// what the observer saw of it, kept apart.
///
/// Wire format:
/// ```text
/// [node_id:1][endpoint][rack_len:1][rack][intent:1][committed_role:1]
/// [storage_incarnation:16][reachability:1][ready:1][answer_age_us:8]
/// ```
///
/// `answer_age_us` is `NO_ANSWER_AGE` without an answer in the observed
/// metadata view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterMemberResponse {
    /// Node id, below [`CLUSTER_NODE_SLOTS`](crate::primitives::cluster::CLUSTER_NODE_SLOTS).
    /// Decode refuses a larger id. Ids can be sparse.
    pub node_id: u8,
    /// Addresses of the node.
    pub endpoint: WireNodeEndpoint,
    /// Rack of the node, `None` when it has none.
    pub rack: Option<WireName>,
    /// The membership the node is meant to have.
    pub intent: WireMemberIntent,
    /// The membership the metadata group committed for the node.
    pub committed_role: WireCommittedRole,
    /// 0 for a static slot no disk is bound to yet.
    pub storage_incarnation: u128,
    /// Whether the observer heard from the node in the observed metadata view.
    pub reachability: WireReachability,
    /// The node is reachable and answered a recent probe of the metadata primary as ready to
    /// take partition primaries. Only the metadata primary reports `true`.
    pub ready: bool,
    /// Microseconds since the node answered a probe of the observed metadata view,
    /// [`NO_ANSWER_AGE`](crate::primitives::cluster::NO_ANSWER_AGE) without an answer.
    pub answer_age_us: u64,
}

const HEAD_SIZE: usize = 16 + 8 + CLUSTER_OBSERVATION_SIZE + 8;
const MEMBER_TAIL_SIZE: usize = 1 + 1 + 16 + 1 + 1 + 8;

impl WireEncode for ClusterMemberResponse {
    fn encoded_size(&self) -> usize {
        1 + self.endpoint.encoded_size()
            + optional_wire_name_size(self.rack.as_ref())
            + MEMBER_TAIL_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u8(self.node_id);
        self.endpoint.encode(buf);
        put_optional_name(buf, self.rack.as_ref());
        buf.put_u8(self.intent.as_u8());
        buf.put_u8(self.committed_role.as_u8());
        buf.put_u128_le(self.storage_incarnation);
        buf.put_u8(self.reachability.as_u8());
        put_flag(buf, self.ready);
        buf.put_u64_le(self.answer_age_us);
    }
}

impl WireDecode for ClusterMemberResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let node_id = check_node_id(read_u8(buf, 0)?, 0)?;
        let (endpoint, endpoint_size) = WireNodeEndpoint::decode(buf.get(1..).unwrap_or_default())?;
        let (rack, rack_size) = read_optional_name(buf, 1 + endpoint_size)?;
        let tail = 1 + endpoint_size + rack_size;
        Ok((
            Self {
                node_id,
                endpoint,
                rack,
                intent: WireMemberIntent::from_code(read_u8(buf, tail)?)?,
                committed_role: WireCommittedRole::from_code(read_u8(buf, tail + 1)?)?,
                storage_incarnation: read_u128_le(buf, tail + 2)?,
                reachability: WireReachability::from_code(read_u8(buf, tail + 18)?)?,
                ready: read_flag(buf, tail + 19)?,
                answer_age_us: read_u64_le(buf, tail + 20)?,
            },
            tail + MEMBER_TAIL_SIZE,
        ))
    }
}

impl WireEncode for ClusterMembersResponse {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE + self.members.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.cluster_id);
        buf.put_u64_le(self.revision);
        self.observation.encode(buf);
        buf.put_u64_le(self.active_operation);
        self.members.encode(buf);
    }
}

impl WireDecode for ClusterMembersResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let cluster_id = read_u128_le(buf, 0)?;
        let revision = read_u64_le(buf, 16)?;
        let (observation, _) = WireClusterObservation::decode(buf.get(24..).unwrap_or_default())?;
        let active_operation = read_u64_le(buf, 24 + CLUSTER_OBSERVATION_SIZE)?;
        let (members, consumed) = PageResponse::decode(buf.get(HEAD_SIZE..).unwrap_or_default())?;
        Ok((
            Self {
                cluster_id,
                revision,
                observation,
                active_operation,
                members,
            },
            HEAD_SIZE + consumed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::cluster::{NO_ANSWER_AGE, WireObserverRole};
    use crate::primitives::page::WirePageCursor;

    fn member(node_id: u8, intent: WireMemberIntent) -> ClusterMemberResponse {
        ClusterMemberResponse {
            node_id,
            endpoint: WireNodeEndpoint {
                name: WireName::new("n").unwrap(),
                ip: WireName::new("1.2.3.4").unwrap(),
                tcp: 1,
                quic: 0,
                http: 0,
                websocket: 0,
                replica: 2,
            },
            rack: None,
            intent,
            committed_role: WireCommittedRole::Voter,
            storage_incarnation: 0,
            reachability: WireReachability::Reachable,
            ready: true,
            answer_age_us: 1500,
        }
    }

    fn response() -> ClusterMembersResponse {
        ClusterMembersResponse {
            cluster_id: 0x0102,
            revision: 9,
            observation: WireClusterObservation {
                metadata_view: 6,
                configuration_epoch: 0,
                observer: 1,
                observer_role: WireObserverRole::Primary,
                served_at_us: 7,
            },
            active_operation: 0,
            members: PageResponse {
                items: vec![
                    member(0, WireMemberIntent::Voter),
                    ClusterMemberResponse {
                        rack: Some(WireName::new("r2").unwrap()),
                        committed_role: WireCommittedRole::None,
                        reachability: WireReachability::Unknown,
                        ready: false,
                        answer_age_us: NO_ANSWER_AGE,
                        storage_incarnation: u128::MAX,
                        ..member(5, WireMemberIntent::Learner)
                    },
                ],
                next: Some(WirePageCursor::Id(5)),
            },
        }
    }

    #[test]
    fn given_a_member_when_encoding_should_pin_the_bytes() {
        let bytes = member(0, WireMemberIntent::Voter).to_bytes();
        let mut expected = vec![0, 1, b'n', 7];
        expected.extend_from_slice(b"1.2.3.4");
        expected.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 1, 1]);
        expected.extend_from_slice(&[0; 16]);
        expected.extend_from_slice(&[1, 1, 0xdc, 0x05, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[test]
    fn given_a_page_when_round_tripping_should_keep_the_head_and_the_members() {
        let response = response();
        let bytes = response.to_bytes();
        assert_eq!(bytes.len(), response.encoded_size());
        assert_eq!(&bytes[..16], &0x0102u128.to_le_bytes());
        assert_eq!(bytes[16 + 8 + 13], WireObserverRole::Primary.as_u8());
        assert_eq!(
            ClusterMembersResponse::decode(&bytes).unwrap(),
            (response, bytes.len())
        );
    }

    #[test]
    fn given_an_active_operation_when_round_tripping_should_keep_it() {
        let response = ClusterMembersResponse {
            active_operation: 0x0a0b_0c0d,
            ..response()
        };
        let bytes = response.to_bytes();
        assert_eq!(
            ClusterMembersResponse::decode(&bytes),
            Ok((response, bytes.len()))
        );
    }

    #[test]
    fn given_a_truncated_padded_or_out_of_range_page_when_decoding_should_refuse() {
        let mut bytes = response().to_bytes().to_vec();
        for length in 0..bytes.len() {
            assert!(ClusterMembersResponse::decode(&bytes[..length]).is_err());
        }
        let mut out_of_range = bytes.clone();
        // The first member's node id follows the 10 byte cursor and the count.
        out_of_range[HEAD_SIZE + 10 + 4] = 32;
        assert!(ClusterMembersResponse::decode(&out_of_range).is_err());
        bytes.push(0);
        assert!(ClusterMembersResponse::decode(&bytes).is_err());
    }
}
