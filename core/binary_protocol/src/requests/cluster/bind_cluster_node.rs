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
use crate::codec::{WireDecode, WireEncode, read_u64_le, read_u128_le};
use bytes::{BufMut, BytesMut};

/// Bind the disk of a joining node to its admission, once. The seed that
/// verified the node's grant proposes it, no client sends it.
///
/// Wire format:
/// ```text
/// [operation_id:8][storage_incarnation:16][certificate:0 or 32]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindClusterNodeRequest {
    /// Admission operation whose node binds its disk.
    pub operation_id: u64,
    /// Storage incarnation of the joining node's disk.
    pub storage_incarnation: u128,
    /// Certificate fingerprint presented by the joining node, when available.
    pub certificate: Option<[u8; 32]>,
}

const BIND_SIZE: usize = 8 + 16;

impl WireEncode for BindClusterNodeRequest {
    fn encoded_size(&self) -> usize {
        BIND_SIZE + self.certificate.as_slice().len() * 32
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u128_le(self.storage_incarnation);
        if let Some(certificate) = self.certificate {
            buf.extend_from_slice(&certificate);
        }
    }
}

impl WireDecode for BindClusterNodeRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let operation_id = read_u64_le(buf, 0)?;
        let storage_incarnation = read_u128_le(buf, 8)?;
        let certificate =
            match &buf[BIND_SIZE..] {
                [] => None,
                bytes => Some(bytes.try_into().map_err(|_| {
                    WireError::Validation("invalid certificate digest length".into())
                })?),
            };
        Ok((
            Self {
                operation_id,
                storage_incarnation,
                certificate,
            },
            buf.len(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_bind_when_encoding_should_pin_the_bytes() {
        let bind = BindClusterNodeRequest {
            operation_id: 12,
            storage_incarnation: u128::MAX,
            certificate: None,
        };
        let bytes = bind.to_bytes();
        let mut expected = vec![12, 0, 0, 0, 0, 0, 0, 0];
        expected.extend_from_slice(&[0xff; 16]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            BindClusterNodeRequest::decode(&bytes).unwrap(),
            (bind, BIND_SIZE)
        );
        for length in 0..bytes.len() {
            assert!(BindClusterNodeRequest::decode(&bytes[..length]).is_err());
        }
        let mut pinned = expected.clone();
        pinned.extend_from_slice(&[0x5a; 32]);
        assert_eq!(
            BindClusterNodeRequest::decode_from(&pinned)
                .expect("pinned bind")
                .to_bytes(),
            pinned
        );
        expected.push(0);
        assert!(BindClusterNodeRequest::decode(&expected).is_err());
    }
}
