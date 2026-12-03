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
use std::borrow::Cow;

/// Bind the disk of a joining node to its admission, once. The seed that
/// verified the node's grant proposes it, no client sends it.
///
/// Wire format:
/// ```text
/// [operation_id:8][storage_incarnation:16]
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindClusterNodeRequest {
    pub operation_id: u64,
    pub storage_incarnation: u128,
}

const BIND_SIZE: usize = 8 + 16;

impl WireEncode for BindClusterNodeRequest {
    fn encoded_size(&self) -> usize {
        BIND_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u128_le(self.storage_incarnation);
    }
}

impl WireDecode for BindClusterNodeRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let operation_id = read_u64_le(buf, 0)?;
        let storage_incarnation = read_u128_le(buf, 8)?;
        if buf.len() != BIND_SIZE {
            return Err(WireError::Validation(Cow::Owned(format!(
                "{} bytes after a cluster node bind",
                buf.len() - BIND_SIZE
            ))));
        }
        Ok((
            Self {
                operation_id,
                storage_incarnation,
            },
            BIND_SIZE,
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
        expected.push(0);
        assert!(BindClusterNodeRequest::decode(&expected).is_err());
    }
}
