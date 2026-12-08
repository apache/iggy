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
    CLUSTER_OBSERVATION_SIZE, WireClusterBlocker, WireClusterObservation, WireClusterOperationKind,
    WireClusterOperationState, check_node_id,
};
use crate::primitives::metadata_changes::{put_flag, read_flag};
use crate::responses::page::PageResponse;
use bytes::{BufMut, BytesMut};

/// `GetClusterOperation` response: the durable record of one operation,
/// who observed its groups and when, then one page of group progress.
///
/// Wire format:
/// ```text
/// [operation_id:8][request_id:16][kind:1][state:1][revision:8][node_id:1]
/// [created_at_us:8][expires_at_us:8][updated_op:8][bound_incarnation:16]
/// [blocker:1][observation][page of ClusterGroupProgressResponse]
/// ```
///
/// No grant, verifier or secret is part of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterOperationResponse {
    pub operation_id: u64,
    pub request_id: u128,
    pub kind: WireClusterOperationKind,
    pub state: WireClusterOperationState,
    /// The membership revision now.
    pub revision: u64,
    pub node_id: u8,
    pub created_at_us: u64,
    pub expires_at_us: u64,
    /// The metadata op of the operation's last change.
    pub updated_op: u64,
    /// 0 until a disk is bound.
    pub bound_incarnation: u128,
    pub blocker: WireClusterBlocker,
    pub observation: WireClusterObservation,
    pub groups: PageResponse<ClusterGroupProgressResponse>,
}

/// What the observer last heard of one partition group.
///
/// Wire format:
/// ```text
/// [namespace:8][created_revision:8][view:4][commit:8][age_us:8][stale:1]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterGroupProgressResponse {
    pub namespace: u64,
    pub created_revision: u64,
    pub view: u32,
    pub commit: u64,
    /// How long ago the observer received the report.
    pub age_us: u64,
    pub stale: bool,
}

const HEAD_SIZE: usize = 8 + 16 + 1 + 1 + 8 + 1 + 8 + 8 + 8 + 16 + 1 + CLUSTER_OBSERVATION_SIZE;
const GROUP_SIZE: usize = 8 + 8 + 4 + 8 + 8 + 1;

impl WireEncode for ClusterGroupProgressResponse {
    fn encoded_size(&self) -> usize {
        GROUP_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.namespace);
        buf.put_u64_le(self.created_revision);
        buf.put_u32_le(self.view);
        buf.put_u64_le(self.commit);
        buf.put_u64_le(self.age_us);
        put_flag(buf, self.stale);
    }
}

impl WireDecode for ClusterGroupProgressResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((
            Self {
                namespace: read_u64_le(buf, 0)?,
                created_revision: read_u64_le(buf, 8)?,
                view: read_u32_le(buf, 16)?,
                commit: read_u64_le(buf, 20)?,
                age_us: read_u64_le(buf, 28)?,
                stale: read_flag(buf, 36)?,
            },
            GROUP_SIZE,
        ))
    }
}

impl WireEncode for ClusterOperationResponse {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE + self.groups.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u128_le(self.request_id);
        buf.put_u8(self.kind.as_u8());
        buf.put_u8(self.state.as_u8());
        buf.put_u64_le(self.revision);
        buf.put_u8(self.node_id);
        buf.put_u64_le(self.created_at_us);
        buf.put_u64_le(self.expires_at_us);
        buf.put_u64_le(self.updated_op);
        buf.put_u128_le(self.bound_incarnation);
        buf.put_u8(self.blocker.as_u8());
        self.observation.encode(buf);
        self.groups.encode(buf);
    }
}

impl WireDecode for ClusterOperationResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let operation_id = read_u64_le(buf, 0)?;
        let request_id = read_u128_le(buf, 8)?;
        let kind = WireClusterOperationKind::from_code(read_u8(buf, 24)?)?;
        let state = WireClusterOperationState::from_code(read_u8(buf, 25)?)?;
        let revision = read_u64_le(buf, 26)?;
        let node_id = check_node_id(read_u8(buf, 34)?, 34)?;
        let created_at_us = read_u64_le(buf, 35)?;
        let expires_at_us = read_u64_le(buf, 43)?;
        let updated_op = read_u64_le(buf, 51)?;
        let bound_incarnation = read_u128_le(buf, 59)?;
        let blocker = WireClusterBlocker::from_code(read_u8(buf, 75)?)?;
        let (observation, _) = WireClusterObservation::decode(buf.get(76..).unwrap_or_default())?;
        let (groups, consumed) = PageResponse::decode(buf.get(HEAD_SIZE..).unwrap_or_default())?;
        Ok((
            Self {
                operation_id,
                request_id,
                kind,
                state,
                revision,
                node_id,
                created_at_us,
                expires_at_us,
                updated_op,
                bound_incarnation,
                blocker,
                observation,
                groups,
            },
            HEAD_SIZE + consumed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::cluster::WireObserverRole;
    use crate::primitives::page::WirePageCursor;

    fn group() -> ClusterGroupProgressResponse {
        ClusterGroupProgressResponse {
            namespace: 1,
            created_revision: 2,
            view: 4,
            commit: 5,
            age_us: 8,
            stale: true,
        }
    }

    fn response() -> ClusterOperationResponse {
        ClusterOperationResponse {
            operation_id: 40,
            request_id: 0x0102,
            kind: WireClusterOperationKind::Admission,
            state: WireClusterOperationState::Pending,
            revision: 40,
            node_id: 3,
            created_at_us: 11,
            expires_at_us: 12,
            updated_op: 40,
            bound_incarnation: 0,
            blocker: WireClusterBlocker::AwaitingJoiner,
            observation: WireClusterObservation {
                metadata_view: 2,
                configuration_epoch: 1,
                observer: 0,
                observer_role: WireObserverRole::Backup,
                served_at_us: 13,
            },
            groups: PageResponse {
                items: vec![group()],
                next: Some(WirePageCursor::Id(1)),
            },
        }
    }

    #[test]
    fn given_a_group_when_encoding_should_pin_the_bytes() {
        let bytes = group().to_bytes();
        let mut expected = Vec::new();
        for (value, width) in [(1u64, 8), (2, 8), (4, 4), (5, 8), (8, 8)] {
            expected.extend_from_slice(&value.to_le_bytes()[..width]);
        }
        expected.push(1);
        assert_eq!(&bytes[..], &expected[..]);
    }

    #[test]
    fn given_an_operation_when_round_tripping_should_keep_every_field() {
        let response = response();
        let bytes = response.to_bytes();
        assert_eq!(bytes.len(), response.encoded_size());
        assert_eq!(bytes.len(), HEAD_SIZE + 10 + 4 + GROUP_SIZE);
        assert_eq!(bytes[24], WireClusterOperationKind::Admission.as_u8());
        assert_eq!(bytes[75], WireClusterBlocker::AwaitingJoiner.as_u8());
        assert_eq!(
            ClusterOperationResponse::decode(&bytes).unwrap(),
            (response, bytes.len())
        );
    }

    #[test]
    fn given_a_truncated_or_padded_operation_when_decoding_should_refuse() {
        let mut bytes = response().to_bytes().to_vec();
        for length in 0..bytes.len() {
            assert!(ClusterOperationResponse::decode(&bytes[..length]).is_err());
        }
        bytes.push(0);
        assert!(ClusterOperationResponse::decode(&bytes).is_err());
    }
}
