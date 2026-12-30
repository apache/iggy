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

use super::{LocalExpiry, read_record, replace_record};
use crate::WalStorage;
use consensus::state_artifact_checksum;
use std::io;

/// The append position installed with a verified local expiry record.
pub const EXPIRY_RESERVATION_FILE: &str = "local.expiry-reservation";

/// An expiry install can plant a WAL-backed empty tail without any sealed
/// predecessor. Remember its two bounds so that retention can later cross
/// this exact unused lease when the planted segment itself expires.
pub struct ExpiryReservation {
    pub(crate) prefix: LocalExpiry,
    pub(crate) start: u64,
}

impl ExpiryReservation {
    const ENCODED_LEN: usize = 48;
    const RANGE_ENCODED_LEN: usize = 56;

    fn encode(&self) -> Vec<u8> {
        let (magic, length) = if self.prefix.start == 0 {
            (b"IGGYEXRS", Self::ENCODED_LEN)
        } else {
            (b"IGGYEXRR", Self::RANGE_ENCODED_LEN)
        };
        let mut bytes = Vec::with_capacity(length);
        bytes.extend_from_slice(magic);
        bytes.extend_from_slice(&self.prefix.group.to_le_bytes());
        bytes.extend_from_slice(&self.prefix.incarnation.to_le_bytes());
        if self.prefix.start != 0 {
            bytes.extend_from_slice(&self.prefix.start.to_le_bytes());
        }
        bytes.extend_from_slice(&self.prefix.through.to_le_bytes());
        bytes.extend_from_slice(&self.start.to_le_bytes());
        bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
        bytes
    }

    #[cfg(test)]
    pub(crate) async fn matches(
        directory: &str,
        prefix: LocalExpiry,
        start: u64,
    ) -> io::Result<bool> {
        Self::matches_with_storage(&WalStorage::default(), directory, prefix, start).await
    }

    pub(crate) async fn matches_with_storage(
        storage: &WalStorage,
        directory: &str,
        prefix: LocalExpiry,
        start: u64,
    ) -> io::Result<bool> {
        let expected = Self { prefix, start };
        if prefix
            .through
            .checked_add(1)
            .is_none_or(|next| next >= start)
        {
            return Ok(false);
        }
        Ok(read_record(
            storage,
            directory,
            EXPIRY_RESERVATION_FILE,
            &[Self::ENCODED_LEN, Self::RANGE_ENCODED_LEN],
        )
        .await?
        .is_some_and(|bytes| bytes.as_slice() == expected.encode()))
    }

    #[cfg(test)]
    pub(crate) async fn replace(&self, directory: &str) -> io::Result<()> {
        self.replace_with_storage(&WalStorage::default(), directory)
            .await
    }

    pub(crate) async fn replace_with_storage(
        &self,
        storage: &WalStorage,
        directory: &str,
    ) -> io::Result<()> {
        replace_record(storage, directory, EXPIRY_RESERVATION_FILE, self.encode()).await
    }
}

#[cfg(test)]
mod tests {
    use super::{EXPIRY_RESERVATION_FILE, ExpiryReservation, LocalExpiry};

    #[compio::test]
    async fn given_an_installed_expiry_reservation_when_crossing_a_gap_should_require_both_exact_bounds()
     {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().to_str().unwrap();
        let prefix = LocalExpiry {
            group: 11,
            incarnation: 2,
            start: 0,
            through: 0,
        };
        let record = ExpiryReservation { prefix, start: 100 };
        assert!(!ExpiryReservation::matches(dir, prefix, 100).await.unwrap());
        record.replace(dir).await.unwrap();
        assert!(ExpiryReservation::matches(dir, prefix, 100).await.unwrap());
        for (other, start) in [
            (
                LocalExpiry {
                    group: 12,
                    ..prefix
                },
                100,
            ),
            (
                LocalExpiry {
                    incarnation: 3,
                    ..prefix
                },
                100,
            ),
            (
                LocalExpiry {
                    through: 1,
                    ..prefix
                },
                100,
            ),
            (prefix, 99),
            (prefix, 101),
            (prefix, 1),
        ] {
            assert!(!ExpiryReservation::matches(dir, other, start).await.unwrap());
        }
        let mut bytes = record.encode();
        bytes[40] ^= 1;
        std::fs::write(root.path().join(EXPIRY_RESERVATION_FILE), bytes).unwrap();
        assert!(!ExpiryReservation::matches(dir, prefix, 100).await.unwrap());
    }
}
