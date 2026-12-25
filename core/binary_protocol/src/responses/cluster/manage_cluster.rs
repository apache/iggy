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
use crate::codec::{WireDecode, WireEncode, read_u8, read_u64_le};
use crate::primitives::cluster::check_node_id;
use crate::primitives::metadata_changes::{put_flag, read_flag};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// The committed result payload of a `ManageCluster` request.
///
/// Wire format: `[operation_id:8][revision:8][node_id:1][existing:1]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManageClusterResponse {
    /// Id of the operation that the request started or names. A cancel of
    /// an evacuation, redistribution or replacement whose own metadata voter
    /// change is open names that voter change instead, which it cancelled
    /// with the operation.
    pub operation_id: u64,
    /// The membership revision after the request.
    pub revision: u64,
    /// The slot of the operation's node. For a metadata voter change, the
    /// voter that leads its target.
    pub node_id: u8,
    /// The request was applied before, and this is its operation.
    pub existing: bool,
}

const SIZE: usize = 8 + 8 + 1 + 1;

impl WireEncode for ManageClusterResponse {
    fn encoded_size(&self) -> usize {
        SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u64_le(self.revision);
        buf.put_u8(self.node_id);
        put_flag(buf, self.existing);
    }
}

impl WireDecode for ManageClusterResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        if buf.len() > SIZE {
            return Err(WireError::Validation(Cow::Owned(format!(
                "{} bytes after a cluster operation reply",
                buf.len() - SIZE
            ))));
        }
        Ok((
            Self {
                operation_id: read_u64_le(buf, 0)?,
                revision: read_u64_le(buf, 8)?,
                node_id: check_node_id(read_u8(buf, 16)?, 16)?,
                existing: read_flag(buf, 17)?,
            },
            SIZE,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_reply_when_encoding_should_pin_the_bytes_and_refuse_a_cut() {
        let reply = ManageClusterResponse {
            operation_id: 0x0102,
            revision: 3,
            node_id: 4,
            existing: true,
        };
        let bytes = reply.to_bytes();
        assert_eq!(
            &bytes[..],
            &[2, 1, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 4, 1]
        );
        assert_eq!(
            ManageClusterResponse::decode(&bytes).unwrap(),
            (reply, SIZE)
        );
        for length in 0..bytes.len() {
            assert!(ManageClusterResponse::decode(&bytes[..length]).is_err());
        }
        let mut padded = bytes.to_vec();
        padded.push(0);
        assert!(ManageClusterResponse::decode(&padded).is_err());
    }
}
