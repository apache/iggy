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
use crate::codec::{
    WireDecode, WireEncode, read_str, read_u8, read_u32_le, read_u64_le, read_u128_le,
};
use bytes::{BufMut, BytesMut};

/// `GetClusterIdentity` response: what tells this cluster apart from every
/// other one.
///
/// Wire format:
/// ```text
/// [name_len:4 LE][name:N][geo_origin_len:4 LE][geo_origin:N]
/// [has_cluster_uid:1][cluster_uid:16 LE]
/// [predecessor_count:4 LE][predecessor:16 LE]*
/// ```
///
/// `cluster_uid` is on the wire in both cases, and zero when
/// `has_cluster_uid` is 0. A reply that ends after `cluster_uid` names no
/// predecessor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterIdentityResponse {
    /// `cluster.name` of the answering node.
    pub name: String,
    /// `geo.origin` of the answering node, empty when it sets none.
    pub geo_origin: String,
    /// The id of the cluster's metadata change log, `None` until its first
    /// metadata operation committed.
    pub cluster_uid: Option<u128>,
    /// The clusters that lost every disk and whose stores and topics this
    /// cluster took back in an origin recovery. A peer that followed one of
    /// them follows this cluster as its successor.
    pub predecessors: Vec<u128>,
}

// name_len + geo_origin_len + has_cluster_uid + cluster_uid + predecessor_count
const FIXED_SIZE: usize = 4 + 4 + 1 + 16 + 4;

/// The most predecessors a reply names.
pub const MAX_PREDECESSORS: usize = 1024;

impl WireEncode for ClusterIdentityResponse {
    fn encoded_size(&self) -> usize {
        FIXED_SIZE + self.name.len() + self.geo_origin.len() + self.predecessors.len() * 16
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "cluster and origin names are far below 4 GiB"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.name.len() as u32);
        buf.put_slice(self.name.as_bytes());
        buf.put_u32_le(self.geo_origin.len() as u32);
        buf.put_slice(self.geo_origin.as_bytes());
        buf.put_u8(u8::from(self.cluster_uid.is_some()));
        buf.put_u128_le(self.cluster_uid.unwrap_or_default());
        buf.put_u32_le(self.predecessors.len() as u32);
        for predecessor in &self.predecessors {
            buf.put_u128_le(*predecessor);
        }
    }
}

impl WireDecode for ClusterIdentityResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let name_len = read_u32_le(buf, 0)? as usize;
        let name = read_str(buf, 4, name_len)?;
        let pos = 4 + name_len;

        let geo_origin_len = read_u32_le(buf, pos)? as usize;
        let geo_origin = read_str(buf, pos + 4, geo_origin_len)?;
        let pos = pos + 4 + geo_origin_len;

        let has_cluster_uid = match read_u8(buf, pos)? {
            0 => false,
            1 => true,
            other => {
                return Err(WireError::Validation(
                    format!("has_cluster_uid must be 0 or 1, got {other}").into(),
                ));
            }
        };
        let cluster_uid = read_u128_le(buf, pos + 1)?;
        let mut pos = pos + 17;
        let mut predecessors = Vec::new();
        if buf.len() > pos {
            let count = read_u32_le(buf, pos)? as usize;
            if count > MAX_PREDECESSORS {
                return Err(WireError::Validation(
                    format!("a cluster identity names at most {MAX_PREDECESSORS} predecessors, got {count}").into(),
                ));
            }
            pos += 4;
            predecessors.reserve(count);
            for _ in 0..count {
                predecessors.push(read_u128_le(buf, pos)?);
                pos += 16;
            }
        }

        Ok((
            Self {
                name,
                geo_origin,
                cluster_uid: has_cluster_uid.then_some(cluster_uid),
                predecessors,
            },
            pos,
        ))
    }
}

/// [`ClusterIdentityResponse`] as a peer cluster reads it over its link.
///
/// Wire format:
/// ```text
/// [ClusterIdentityResponse][restored_revision:8 LE]?
/// ```
///
/// Every server answers `GetClusterIdentity` with it. A client decodes the
/// identity in front and skips the rest. A reply that ends after the identity
/// says no `restored_revision`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerIdentityResponse {
    /// What tells the cluster apart from every other one.
    pub identity: ClusterIdentityResponse,
    /// The highest revision that a topic which the last origin recovery
    /// restored can have. The cluster created every `geo_link` topic above
    /// it since. `None` when no recovery says it.
    pub restored_revision: Option<u64>,
}

impl WireEncode for PeerIdentityResponse {
    fn encoded_size(&self) -> usize {
        self.identity.encoded_size() + self.restored_revision.map_or(0, |_| 8)
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.identity.encode(buf);
        if let Some(restored_revision) = self.restored_revision {
            buf.put_u64_le(restored_revision);
        }
    }
}

impl WireDecode for PeerIdentityResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let (identity, mut pos) = ClusterIdentityResponse::decode(buf)?;
        let mut restored_revision = None;
        if buf.len() > pos {
            restored_revision = Some(read_u64_le(buf, pos)?);
            pos += 8;
        }
        Ok((
            Self {
                identity,
                restored_revision,
            },
            pos,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identity(cluster_uid: Option<u128>) -> ClusterIdentityResponse {
        ClusterIdentityResponse {
            name: "iggy-cluster".to_owned(),
            geo_origin: "dc-a".to_owned(),
            cluster_uid,
            predecessors: Vec::new(),
        }
    }

    #[test]
    fn given_an_identity_when_round_tripping_should_keep_every_field() {
        for response in [
            identity(Some(u128::MAX - 7)),
            identity(Some(0)),
            identity(None),
            ClusterIdentityResponse {
                name: String::new(),
                geo_origin: String::new(),
                cluster_uid: None,
                predecessors: Vec::new(),
            },
            ClusterIdentityResponse {
                predecessors: vec![7, u128::MAX],
                ..identity(Some(9))
            },
        ] {
            let bytes = response.to_bytes();
            assert_eq!(bytes.len(), response.encoded_size());
            let (decoded, consumed) = ClusterIdentityResponse::decode(&bytes).unwrap();
            assert_eq!(consumed, bytes.len());
            assert_eq!(decoded, response);
        }
    }

    #[test]
    fn given_a_known_identity_when_encoding_should_match_the_documented_layout() {
        let response = ClusterIdentityResponse {
            name: "c".to_owned(),
            geo_origin: "dc".to_owned(),
            cluster_uid: Some(0x0102),
            predecessors: vec![3],
        };
        let mut expected = vec![1, 0, 0, 0, b'c', 2, 0, 0, 0, b'd', b'c', 1, 2, 1];
        expected.extend_from_slice(&[0; 14]);
        expected.extend_from_slice(&[1, 0, 0, 0, 3]);
        expected.extend_from_slice(&[0; 15]);
        assert_eq!(response.to_bytes().as_ref(), expected.as_slice());
    }

    #[test]
    fn given_a_reply_that_ends_after_the_cluster_uid_when_decoding_should_name_no_predecessor() {
        let response = identity(Some(9));
        let bytes = response.to_bytes();
        let without_count = &bytes[..bytes.len() - 4];

        let (decoded, consumed) = ClusterIdentityResponse::decode(without_count).unwrap();

        assert_eq!(decoded, response);
        assert_eq!(consumed, without_count.len());
    }

    #[test]
    fn given_a_truncated_identity_when_decoding_should_fail() {
        let bytes = ClusterIdentityResponse {
            predecessors: vec![5],
            ..identity(Some(9))
        }
        .to_bytes();
        let without_predecessors = bytes.len() - 4 - 16;
        for end in (0..bytes.len()).filter(|end| *end != without_predecessors) {
            assert!(
                ClusterIdentityResponse::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn given_an_unknown_uid_marker_when_decoding_should_fail() {
        let mut bytes = identity(Some(9)).to_bytes().to_vec();
        let marker = bytes.len() - 4 - 17;
        bytes[marker] = 2;
        assert!(ClusterIdentityResponse::decode(&bytes).is_err());
    }

    #[test]
    fn given_a_peer_identity_when_decoded_should_keep_the_revision_and_still_read_as_an_identity() {
        for restored_revision in [None, Some(0), Some(u64::MAX)] {
            let response = PeerIdentityResponse {
                identity: ClusterIdentityResponse {
                    predecessors: vec![7],
                    ..identity(Some(9))
                },
                restored_revision,
            };
            let bytes = response.to_bytes();
            assert_eq!(bytes.len(), response.encoded_size());
            assert_eq!(
                PeerIdentityResponse::decode(&bytes).unwrap(),
                (response.clone(), bytes.len())
            );
            assert_eq!(
                ClusterIdentityResponse::decode_from(&bytes).unwrap(),
                response.identity
            );
        }
        let plain = identity(Some(9));
        let decoded = PeerIdentityResponse::decode_from(&plain.to_bytes()).unwrap();
        assert_eq!((decoded.identity, decoded.restored_revision), (plain, None));
    }
}
