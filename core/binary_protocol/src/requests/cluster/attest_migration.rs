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
use crate::codec::{WireDecode, WireEncode, read_u64_le};
use crate::requests::cluster::manage_cluster::{MIGRATION_DIGEST_SIZE, read_digest};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// `AttestMigration` request: the receiving node attests the decision of an
/// export it applied, bound to a fresh challenge.
///
/// Wire format: `[operation_id:8][challenge:32]`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttestMigrationRequest {
    /// Id of the export operation.
    pub operation_id: u64,
    /// Nonzero verifier challenge, echoed inside the keyed digest.
    pub challenge: [u8; MIGRATION_DIGEST_SIZE],
}

impl AttestMigrationRequest {
    /// Encoded size in bytes.
    pub const SIZE: usize = 8 + MIGRATION_DIGEST_SIZE;

    /// Require both the export operation and a fresh challenge.
    ///
    /// # Errors
    /// Returns a validation error if either field is zero.
    pub fn validate(&self) -> Result<(), WireError> {
        if self.operation_id == 0 || self.challenge == [0; MIGRATION_DIGEST_SIZE] {
            return Err(WireError::Validation(Cow::Borrowed(
                "attest migration request needs an operation and a challenge",
            )));
        }
        Ok(())
    }
}

impl WireEncode for AttestMigrationRequest {
    fn encoded_size(&self) -> usize {
        Self::SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_slice(&self.challenge);
    }
}

impl WireDecode for AttestMigrationRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let request = Self {
            operation_id: read_u64_le(buf, 0)?,
            challenge: read_digest(buf, 8)?,
        };
        if buf.len() != Self::SIZE {
            return Err(WireError::Validation(Cow::Borrowed(
                "attest migration request has trailing bytes",
            )));
        }
        request.validate()?;
        Ok((request, Self::SIZE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_request_when_encoding_should_pin_the_bytes() {
        let request = AttestMigrationRequest {
            operation_id: 0x0102,
            challenge: [7; MIGRATION_DIGEST_SIZE],
        };
        let bytes = request.to_bytes();
        let mut expected = vec![2, 1, 0, 0, 0, 0, 0, 0];
        expected.extend_from_slice(&[7; MIGRATION_DIGEST_SIZE]);
        assert_eq!(&bytes[..], &expected[..]);
        assert_eq!(
            AttestMigrationRequest::decode(&bytes).expect("decode"),
            (request, AttestMigrationRequest::SIZE)
        );
        for length in 0..bytes.len() {
            assert!(AttestMigrationRequest::decode(&bytes[..length]).is_err());
        }
        assert!(AttestMigrationRequest::decode(&[&bytes[..], &[0]].concat()).is_err());
    }

    #[test]
    fn given_a_zero_operation_or_challenge_when_decoding_should_refuse() {
        for request in [
            AttestMigrationRequest {
                operation_id: 0,
                challenge: [7; MIGRATION_DIGEST_SIZE],
            },
            AttestMigrationRequest {
                operation_id: 1,
                challenge: [0; MIGRATION_DIGEST_SIZE],
            },
        ] {
            assert!(AttestMigrationRequest::decode(&request.to_bytes()).is_err());
        }
    }
}
