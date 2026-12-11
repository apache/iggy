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
use crate::codec::{WireDecode, WireEncode, read_u32_le};
use crate::requests::cluster::ManageClusterRequest;
use bytes::{BufMut, BytesMut};

/// A `ManageCluster` request after prepare, with what the metadata primary
/// knew of the cluster, so every replica applies it the same way.
///
/// Wire format:
/// ```text
/// [static_roster:4][ManageClusterRequest]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManageClusterResolvedRequest {
    /// Bit `n` for node `n` of the static roster.
    pub static_roster: u32,
    /// The client request as it was sent.
    pub request: ManageClusterRequest,
}

const STATIC_ROSTER_SIZE: usize = 4;

impl WireEncode for ManageClusterResolvedRequest {
    fn encoded_size(&self) -> usize {
        STATIC_ROSTER_SIZE + self.request.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.static_roster);
        self.request.encode(buf);
    }
}

impl WireDecode for ManageClusterResolvedRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let static_roster = read_u32_le(buf, 0)?;
        let (request, consumed) =
            ManageClusterRequest::decode(buf.get(STATIC_ROSTER_SIZE..).unwrap_or_default())?;
        Ok((
            Self {
                static_roster,
                request,
            },
            STATIC_ROSTER_SIZE + consumed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::requests::cluster::WireClusterAction;

    fn resolved() -> ManageClusterResolvedRequest {
        ManageClusterResolvedRequest {
            static_roster: 0b111,
            request: ManageClusterRequest {
                request_id: 4,
                expected_revision: 10,
                action: WireClusterAction::CancelAdmission { operation_id: 12 },
            },
        }
    }

    #[test]
    fn given_a_resolved_request_when_encoding_should_lead_with_the_static_roster() {
        let resolved = resolved();
        let bytes = resolved.to_bytes();
        assert_eq!(bytes.len(), resolved.encoded_size());
        assert_eq!(&bytes[..4], &[7, 0, 0, 0]);
        assert_eq!(&bytes[4..], &resolved.request.to_bytes()[..]);
        assert_eq!(
            ManageClusterResolvedRequest::decode(&bytes).unwrap(),
            (resolved, bytes.len())
        );
    }

    #[test]
    fn given_a_truncated_or_padded_resolved_request_when_decoding_should_refuse() {
        let mut bytes = resolved().to_bytes().to_vec();
        for length in 0..bytes.len() {
            assert!(ManageClusterResolvedRequest::decode(&bytes[..length]).is_err());
        }
        bytes.push(0);
        assert!(ManageClusterResolvedRequest::decode(&bytes).is_err());
    }
}
