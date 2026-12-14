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
use crate::primitives::cluster::check_node_id;
use crate::requests::cluster::manage_cluster::{MIGRATION_DIGEST_SIZE, read_digest};
use bytes::{BufMut, BytesMut};
use std::borrow::Cow;

/// `AttestMigration` response: what the answering node applied for the
/// decision of an export, keyed under its own attestation key.
///
/// Wire format:
/// ```text
/// [operation_id:8][slot:1][disk:16][boot:16][decision_op:8][decision_checksum:16]
/// [configuration_epoch:8][decision_digest:32][challenge:32][mac:32]
/// ```
///
/// `mac` covers the versioned attestation domain followed by every byte before it.
/// The decision digest binds the source operation, migration ID, generation,
/// destination cluster, decision kind and contents, and decision op and checksum.
/// Verify the voter and disk against the expected source cluster before counting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationAttestationResponse {
    /// Id of the export operation.
    pub operation_id: u64,
    /// Slot of the answering node.
    pub slot: u8,
    /// Storage incarnation of the answering node.
    pub disk: u128,
    /// Boot identity of the answering process.
    pub boot: u128,
    /// Metadata op that committed the decision.
    pub decision_op: u64,
    /// Checksum of the decision prepare.
    pub decision_checksum: u128,
    /// Metadata configuration epoch the node applied the decision under.
    pub configuration_epoch: u64,
    /// Digest of the committed decision record.
    pub decision_digest: [u8; MIGRATION_DIGEST_SIZE],
    /// The verifier's challenge.
    pub challenge: [u8; MIGRATION_DIGEST_SIZE],
    /// Keyed BLAKE3 of the signed bytes.
    pub mac: [u8; MIGRATION_DIGEST_SIZE],
}

impl MigrationAttestationResponse {
    /// Encoded size in bytes.
    pub const SIZE: usize = Self::SIGNED_SIZE + MIGRATION_DIGEST_SIZE;
    /// Number of response bytes after the domain tag in the signed input.
    pub const SIGNED_SIZE: usize = 8 + 1 + 16 + 16 + 8 + 16 + 8 + 2 * MIGRATION_DIGEST_SIZE;

    /// The canonical bytes the keyed digest covers.
    #[must_use]
    pub fn signed_bytes(&self) -> BytesMut {
        const DOMAIN: &[u8] = b"iggy/migration/attestation/v1\0";
        let mut buf = BytesMut::with_capacity(DOMAIN.len() + Self::SIGNED_SIZE);
        buf.put_slice(DOMAIN);
        self.encode_signed(&mut buf);
        buf
    }

    fn encode_signed(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u8(self.slot);
        buf.put_u128_le(self.disk);
        buf.put_u128_le(self.boot);
        buf.put_u64_le(self.decision_op);
        buf.put_u128_le(self.decision_checksum);
        buf.put_u64_le(self.configuration_epoch);
        buf.put_slice(&self.decision_digest);
        buf.put_slice(&self.challenge);
    }
}

impl WireEncode for MigrationAttestationResponse {
    fn encoded_size(&self) -> usize {
        Self::SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        self.encode_signed(buf);
        buf.put_slice(&self.mac);
    }
}

impl WireDecode for MigrationAttestationResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let response = Self {
            operation_id: read_u64_le(buf, 0)?,
            slot: check_node_id(read_u8(buf, 8)?, 8)?,
            disk: read_u128_le(buf, 9)?,
            boot: read_u128_le(buf, 25)?,
            decision_op: read_u64_le(buf, 41)?,
            decision_checksum: read_u128_le(buf, 49)?,
            configuration_epoch: read_u64_le(buf, 65)?,
            decision_digest: read_digest(buf, 73)?,
            challenge: read_digest(buf, 105)?,
            mac: read_digest(buf, 137)?,
        };
        if buf.len() != Self::SIZE {
            return Err(WireError::Validation(Cow::Borrowed(
                "migration attestation has trailing bytes",
            )));
        }
        if response.operation_id == 0 || response.decision_op == 0 || response.disk == 0 {
            return Err(WireError::Validation(Cow::Borrowed(
                "migration attestation names no decision or disk",
            )));
        }
        Ok((response, Self::SIZE))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attestation() -> MigrationAttestationResponse {
        MigrationAttestationResponse {
            operation_id: 9,
            slot: 2,
            disk: 3,
            boot: 4,
            decision_op: 5,
            decision_checksum: 6,
            configuration_epoch: 7,
            decision_digest: [8; MIGRATION_DIGEST_SIZE],
            challenge: [9; MIGRATION_DIGEST_SIZE],
            mac: [10; MIGRATION_DIGEST_SIZE],
        }
    }

    #[test]
    fn given_an_attestation_when_encoding_should_sign_every_byte_before_the_mac() {
        let response = attestation();
        let bytes = response.to_bytes();
        assert_eq!(bytes.len(), MigrationAttestationResponse::SIZE);
        assert_eq!(
            &bytes[..MigrationAttestationResponse::SIGNED_SIZE],
            response
                .signed_bytes()
                .strip_prefix(b"iggy/migration/attestation/v1\0")
                .unwrap()
        );
        assert_eq!(bytes[8], 2);
        assert_eq!(&bytes[105..137], &[9; MIGRATION_DIGEST_SIZE]);
        assert_eq!(&bytes[137..], &[10; MIGRATION_DIGEST_SIZE]);
        assert_eq!(
            MigrationAttestationResponse::decode(&bytes).expect("decode"),
            (response, MigrationAttestationResponse::SIZE)
        );
        for length in 0..bytes.len() {
            assert!(MigrationAttestationResponse::decode(&bytes[..length]).is_err());
        }
    }

    #[test]
    fn given_a_slot_of_32_or_no_decision_when_decoding_should_refuse() {
        let mut slot = attestation().to_bytes().to_vec();
        slot[8] = 32;
        assert!(MigrationAttestationResponse::decode(&slot).is_err());
        let undecided = MigrationAttestationResponse {
            decision_op: 0,
            ..attestation()
        };
        assert!(MigrationAttestationResponse::decode(&undecided.to_bytes()).is_err());
    }
}
