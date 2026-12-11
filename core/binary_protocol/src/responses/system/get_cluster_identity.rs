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
use crate::codec::{WireDecode, WireEncode, read_str, read_u8, read_u32_le, read_u128_le};
use bytes::{BufMut, BytesMut};

/// `GetClusterIdentity` response: what tells this cluster apart from every
/// other one.
///
/// Wire format:
/// ```text
/// [name_len:4 LE][name:N][geo_origin_len:4 LE][geo_origin:N]
/// [has_cluster_uid:1][cluster_uid:16 LE]
/// ```
///
/// `cluster_uid` is on the wire in both cases, and zero when
/// `has_cluster_uid` is 0, so the reply has one length for a given pair of
/// names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterIdentityResponse {
    /// `cluster.name` of the answering node.
    pub name: String,
    /// `geo.origin` of the answering node, empty when it sets none.
    pub geo_origin: String,
    /// The id of the cluster's metadata change log, `None` until its first
    /// metadata operation committed.
    pub cluster_uid: Option<u128>,
}

// name_len + geo_origin_len + has_cluster_uid + cluster_uid
const FIXED_SIZE: usize = 4 + 4 + 1 + 16;

impl WireEncode for ClusterIdentityResponse {
    fn encoded_size(&self) -> usize {
        FIXED_SIZE + self.name.len() + self.geo_origin.len()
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

        Ok((
            Self {
                name,
                geo_origin,
                cluster_uid: has_cluster_uid.then_some(cluster_uid),
            },
            pos + 17,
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
        };
        let mut expected = vec![1, 0, 0, 0, b'c', 2, 0, 0, 0, b'd', b'c', 1, 2, 1];
        expected.extend_from_slice(&[0; 14]);
        assert_eq!(response.to_bytes().as_ref(), expected.as_slice());
    }

    #[test]
    fn given_a_truncated_identity_when_decoding_should_fail() {
        let bytes = identity(Some(9)).to_bytes();
        for end in 0..bytes.len() {
            assert!(
                ClusterIdentityResponse::decode(&bytes[..end]).is_err(),
                "expected error for truncation at byte {end}"
            );
        }
    }

    #[test]
    fn given_an_unknown_uid_marker_when_decoding_should_fail() {
        let mut bytes = identity(Some(9)).to_bytes().to_vec();
        let marker = bytes.len() - 17;
        bytes[marker] = 2;
        assert!(ClusterIdentityResponse::decode(&bytes).is_err());
    }
}
