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

use crate::join::JoinError;
use crate::storage_identity::publish_file;
use iggy_common::{StorageIncarnation, calculate_checksum};
use message_bus::replica::join::{DirectoryMember, MAX_JOIN_MEMBERS};
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;

pub const JOIN_RECORD_FILE: &str = "join.record";
const JOIN_RECORD_TEMPORARY_FILE: &str = "join.record.tmp";
/// "IJNR".
const MAGIC: u32 = 0x494A_4E52;
const VERSION: u16 = 1;
const ENDPOINT_LEN: usize = 1 + 16 + 2;
const MEMBER_LEN: usize = 1 + 16 + ENDPOINT_LEN;
/// Magic, version, cluster, operation, slot, incarnation, endpoint,
/// directory revision and member count.
const FIXED_LEN: usize = 4 + 2 + 16 + 8 + 1 + 16 + ENDPOINT_LEN + 8 + 1;
const CHECKSUM_LEN: usize = 8;
const MAX_LEN: usize = FIXED_LEN + MAX_JOIN_MEMBERS * MEMBER_LEN + CHECKSUM_LEN;
const FAMILY_V4: u8 = 4;
const FAMILY_V6: u8 = 6;

/// What an admitted node keeps of its admission, so a restart needs no join secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinRecord {
    pub cluster: u128,
    pub operation_id: u64,
    pub slot: u8,
    pub storage_incarnation: StorageIncarnation,
    pub endpoint: SocketAddr,
    pub directory_revision: u64,
    pub members: Vec<DirectoryMember>,
}

impl JoinRecord {
    /// Read the record in `directory`, `None` when this node was never
    /// admitted. The size is checked before the file is read.
    ///
    /// # Errors
    ///
    /// A file that does not verify, or an I/O error. A bad record is never replaced.
    pub fn load(directory: &Path) -> Result<Option<Self>, JoinError> {
        let path = directory.join(JOIN_RECORD_FILE);
        let length = match std::fs::metadata(&path) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(source) => return Err(JoinError::Record { path, source }),
        };
        let fits = usize::try_from(length)
            .is_ok_and(|length| (FIXED_LEN + CHECKSUM_LEN..=MAX_LEN).contains(&length));
        if !fits {
            return Err(JoinError::RecordCorrupt { path });
        }
        let bytes = std::fs::read(&path).map_err(|source| JoinError::Record {
            path: path.clone(),
            source,
        })?;
        Self::decode(&bytes)
            .map(Some)
            .ok_or(JoinError::RecordCorrupt { path })
    }

    /// Write the record to `directory`, durably and whole.
    ///
    /// # Errors
    ///
    /// [`JoinError::Record`] for an I/O error.
    pub async fn publish(&self, directory: &Path) -> Result<(), JoinError> {
        publish_file(
            directory,
            JOIN_RECORD_FILE,
            JOIN_RECORD_TEMPORARY_FILE,
            self.encode(),
        )
        .await
        .map_err(|source| JoinError::Record {
            path: directory.join(JOIN_RECORD_FILE),
            source,
        })
    }

    fn encode(&self) -> Vec<u8> {
        let members = &self.members[..self.members.len().min(MAX_JOIN_MEMBERS)];
        let mut bytes = Vec::with_capacity(FIXED_LEN + members.len() * MEMBER_LEN + CHECKSUM_LEN);
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&self.cluster.to_le_bytes());
        bytes.extend_from_slice(&self.operation_id.to_le_bytes());
        bytes.push(self.slot);
        bytes.extend_from_slice(&u128::from(self.storage_incarnation).to_le_bytes());
        bytes.extend_from_slice(&encode_endpoint(self.endpoint));
        bytes.extend_from_slice(&self.directory_revision.to_le_bytes());
        bytes.push(u8::try_from(members.len()).unwrap_or(u8::MAX));
        for member in members {
            bytes.push(member.slot);
            bytes.extend_from_slice(&u128::from(member.storage_incarnation).to_le_bytes());
            bytes.extend_from_slice(&encode_endpoint(member.endpoint));
        }
        let checksum = calculate_checksum(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (body, checksum) = bytes.split_at_checked(bytes.len().checked_sub(CHECKSUM_LEN)?)?;
        if body.len() < FIXED_LEN
            || checksum != calculate_checksum(body).to_le_bytes()
            || body[0..4] != MAGIC.to_le_bytes()
            || body[4..6] != VERSION.to_le_bytes()
        {
            return None;
        }
        let count = usize::from(body[FIXED_LEN - 1]);
        if count > MAX_JOIN_MEMBERS || body.len() != FIXED_LEN + count * MEMBER_LEN {
            return None;
        }
        let storage_incarnation = StorageIncarnation::from(read_u128(&body[31..47]));
        if !storage_incarnation.is_bound() {
            return None;
        }
        let (entries, _) = body[FIXED_LEN..].as_chunks::<MEMBER_LEN>();
        let members = entries
            .iter()
            .map(|entry| {
                Some(DirectoryMember {
                    slot: entry[0],
                    storage_incarnation: StorageIncarnation::from(read_u128(&entry[1..17])),
                    endpoint: decode_endpoint(&entry[17..])?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            cluster: read_u128(&body[6..22]),
            operation_id: u64::from_le_bytes(body[22..30].try_into().ok()?),
            slot: body[30],
            storage_incarnation,
            endpoint: decode_endpoint(&body[47..47 + ENDPOINT_LEN])?,
            directory_revision: u64::from_le_bytes(
                body[47 + ENDPOINT_LEN..55 + ENDPOINT_LEN].try_into().ok()?,
            ),
            members,
        })
    }
}

fn encode_endpoint(endpoint: SocketAddr) -> [u8; ENDPOINT_LEN] {
    let mut bytes = [0u8; ENDPOINT_LEN];
    match endpoint.ip() {
        IpAddr::V4(address) => {
            bytes[0] = FAMILY_V4;
            bytes[1..5].copy_from_slice(&address.octets());
        }
        IpAddr::V6(address) => {
            bytes[0] = FAMILY_V6;
            bytes[1..17].copy_from_slice(&address.octets());
        }
    }
    bytes[17..].copy_from_slice(&endpoint.port().to_le_bytes());
    bytes
}

fn decode_endpoint(bytes: &[u8]) -> Option<SocketAddr> {
    let port = u16::from_le_bytes([bytes[17], bytes[18]]);
    let ip = match bytes[0] {
        FAMILY_V4 if bytes[5..17].iter().all(|&byte| byte == 0) => {
            IpAddr::V4(Ipv4Addr::new(bytes[1], bytes[2], bytes[3], bytes[4]))
        }
        FAMILY_V6 => IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(&bytes[1..17]).ok()?)),
        _ => return None,
    };
    Some(SocketAddr::new(ip, port))
}

fn read_u128(bytes: &[u8]) -> u128 {
    let mut value = [0u8; 16];
    value.copy_from_slice(&bytes[..16]);
    u128::from_le_bytes(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn record(members: usize) -> JoinRecord {
        JoinRecord {
            cluster: 0x00C0_FFEE,
            operation_id: 41,
            slot: 3,
            storage_incarnation: StorageIncarnation::from(0xfeed_beef),
            endpoint: "[2001:db8::3]:18073".parse().expect("endpoint"),
            directory_revision: 12,
            members: (0..members)
                .map(|slot| DirectoryMember {
                    slot: u8::try_from(slot).expect("slot"),
                    storage_incarnation: StorageIncarnation::UNBOUND,
                    endpoint: SocketAddr::from((
                        [10, 0, 0, u8::try_from(slot).expect("slot")],
                        18070,
                    )),
                })
                .collect(),
        }
    }

    #[compio::test]
    async fn given_published_record_when_loading_should_return_it_and_leave_no_temporary_file() {
        let directory = tempdir().expect("temporary directory");
        assert_eq!(JoinRecord::load(directory.path()).expect("readable"), None);
        for members in [0, 3, MAX_JOIN_MEMBERS] {
            let written = record(members);
            written.publish(directory.path()).await.expect("published");
            assert_eq!(
                JoinRecord::load(directory.path()).expect("readable"),
                Some(written)
            );
        }
        assert!(!directory.path().join(JOIN_RECORD_TEMPORARY_FILE).exists());
    }

    #[compio::test]
    async fn given_any_flipped_byte_or_wrong_length_when_loading_should_refuse_and_keep_the_file() {
        let directory = tempdir().expect("temporary directory");
        record(2)
            .publish(directory.path())
            .await
            .expect("published");
        let path = directory.path().join(JOIN_RECORD_FILE);
        let intact = std::fs::read(&path).expect("record bytes");
        let flipped = (0..intact.len()).map(|offset| {
            let mut bytes = intact.clone();
            bytes[offset] ^= 0x40;
            bytes
        });
        let resized = [
            intact[..intact.len() - 1].to_vec(),
            [intact.as_slice(), &[0]].concat(),
            vec![0; MAX_LEN + 1],
        ];
        for (case, bytes) in flipped.chain(resized).enumerate() {
            std::fs::write(&path, &bytes).expect("write corruption");
            assert!(
                matches!(
                    JoinRecord::load(directory.path()),
                    Err(JoinError::RecordCorrupt { .. })
                ),
                "case {case}"
            );
            assert_eq!(std::fs::read(&path).expect("still there"), bytes);
        }
    }
}
