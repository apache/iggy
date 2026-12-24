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
use configs::server::ServerConfig;
use consensus::{ConfigurationError, GroupConfiguration, ReplicaSet};
use iggy_common::ReplicaEndpoint;
use iggy_common::{StorageIncarnation, calculate_checksum};
use message_bus::replica::join::{JoinVoters, MAX_JOIN_MEMBERS};
use server_common::replica_endpoint::{MAX_ENDPOINT_LEN, decode_endpoint, encode_endpoint};
use std::io::ErrorKind;
use std::path::Path;

pub const JOIN_RECORD_FILE: &str = "join.record";
const JOIN_RECORD_TEMPORARY_FILE: &str = "join.record.tmp";
/// "IJNR".
const MAGIC: u32 = 0x494A_4E52;
const IP_VERSION: u16 = 1;
const VERSION: u16 = 2;
const PREFIX_LEN: usize = 4 + 2 + 16 + 8 + 1 + 16;
const CHECKSUM_LEN: usize = 8;
const MAX_LEN: usize = PREFIX_LEN
    + 8
    + MAX_ENDPOINT_LEN
    + 1
    + MAX_JOIN_MEMBERS * (1 + MAX_ENDPOINT_LEN)
    + CHECKSUM_LEN
    + JoinVoters::MAX_LEN;

/// What an admitted node keeps of its admission, so a restart needs no join secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinRecord {
    pub(crate) configuration: Option<JoinVoters>,
    pub(crate) cluster: u128,
    pub(crate) operation_id: u64,
    pub(crate) slot: u8,
    pub(crate) storage_incarnation: StorageIncarnation,
    pub(crate) endpoint: ReplicaEndpoint,
    pub(crate) directory_revision: u64,
    pub(crate) voters: Vec<(u8, ReplicaEndpoint)>,
    /// This boot minted the identity of this disk, so the disk has no earlier
    /// life. Not stored, a record read back is of an earlier boot.
    pub(crate) disk_minted: bool,
}

impl JoinRecord {
    /// # Errors
    /// Returns an error if the admitted formation cannot be decoded or validated.
    pub fn restore_formation(&self, config: &mut ServerConfig) -> Result<(), JoinError> {
        if let Some(group) = &self.configuration {
            config.cluster.nodes = serde_json::from_slice(&group.formation).map_err(|_| {
                JoinError::SeedVoterMismatch {
                    operation_id: self.operation_id,
                }
            })?;
            crate::boot::rehearsal::remap_nodes(&mut config.cluster.nodes)
                .map_err(JoinError::Config)?;
            config
                .validate_formation(group.released_slots)
                .map_err(JoinError::Config)?;
        }
        Ok(())
    }

    pub(crate) fn learner_configuration(&self) -> Result<Option<GroupConfiguration>, JoinError> {
        self.configuration
            .as_ref()
            .map(|group| {
                let slots: Vec<_> = group.members.iter().map(|peer| peer.slot).collect();
                let disks: Vec<_> = group
                    .members
                    .iter()
                    .map(|peer| peer.storage_incarnation)
                    .collect();
                let refused = |source| JoinError::LearnerSet {
                    slot: self.slot,
                    source,
                };
                let voters = ReplicaSet::new(&slots)
                    .map_err(|source| refused(ConfigurationError::Members(source)))?;
                GroupConfiguration::new(group.epoch.into(), voters, &disks).map_err(refused)
            })
            .transpose()
    }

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
            .is_ok_and(|length| (PREFIX_LEN + CHECKSUM_LEN..=MAX_LEN).contains(&length));
        if !fits {
            return Err(JoinError::RecordCorrupt { path });
        }
        let bytes = std::fs::read(&path).map_err(|source| JoinError::Record {
            path: path.clone(),
            source,
        })?;
        let mut record = Self::decode(&bytes, &path)?;
        let remap = |slot, endpoint| {
            crate::boot::rehearsal::replica(slot, endpoint)
                .ok_or_else(|| JoinError::RecordCorrupt { path: path.clone() })
        };
        record.endpoint = remap(record.slot, record.endpoint)?;
        for (slot, endpoint) in &mut record.voters {
            *endpoint = remap(*slot, endpoint.clone())?;
        }
        if let Some(configuration) = &mut record.configuration {
            for peer in &mut configuration.members {
                peer.endpoint = remap(peer.slot, peer.endpoint.clone())?;
            }
        }
        Ok(Some(record))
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
        let members = &self.voters[..self.voters.len().min(MAX_JOIN_MEMBERS)];
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&self.cluster.to_le_bytes());
        bytes.extend_from_slice(&self.operation_id.to_le_bytes());
        bytes.push(self.slot);
        bytes.extend_from_slice(&u128::from(self.storage_incarnation).to_le_bytes());
        bytes.extend_from_slice(&self.directory_revision.to_le_bytes());
        encode_endpoint(&mut bytes, &self.endpoint);
        bytes.push(u8::try_from(members.len()).unwrap_or(u8::MAX));
        for (slot, endpoint) in members {
            bytes.push(*slot);
            encode_endpoint(&mut bytes, endpoint);
        }
        if let Some(configuration) = &self.configuration {
            configuration.encode(&mut bytes);
        }
        let checksum = calculate_checksum(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8], path: &Path) -> Result<Self, JoinError> {
        let corrupt = || JoinError::RecordCorrupt {
            path: path.to_owned(),
        };
        if !(PREFIX_LEN + CHECKSUM_LEN..=MAX_LEN).contains(&bytes.len()) {
            return Err(corrupt());
        }
        let (body, checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
        if checksum != calculate_checksum(body).to_le_bytes() || body[0..4] != MAGIC.to_le_bytes() {
            return Err(corrupt());
        }
        let version = u16::from_le_bytes([body[4], body[5]]);
        if !matches!(version, IP_VERSION | VERSION) {
            return Err(JoinError::RecordVersion {
                path: path.to_owned(),
                version,
            });
        }
        Self::decode_body(body, version).ok_or_else(corrupt)
    }

    fn decode_body(body: &[u8], version: u16) -> Option<Self> {
        let operation_id = u64::from_le_bytes(body[22..30].try_into().ok()?);
        let storage_incarnation = StorageIncarnation::from(read_u128(&body[31..47]));
        if !storage_incarnation.is_bound() {
            return None;
        }
        let mut rest = &body[PREFIX_LEN..];
        let directory_revision = if version == IP_VERSION {
            operation_id
        } else {
            u64::from_le_bytes(rest.split_off(..8)?.try_into().ok()?)
        };
        let endpoint = decode_endpoint(&mut rest).ok()?;
        let count = usize::from(*rest.split_off_first()?);
        if count > MAX_JOIN_MEMBERS || (version == IP_VERSION && endpoint.socket().is_none()) {
            return None;
        }
        let mut voters = Vec::with_capacity(count);
        for _ in 0..count {
            let slot = *rest.split_off_first()?;
            let voter = decode_endpoint(&mut rest).ok()?;
            if usize::from(slot) >= MAX_JOIN_MEMBERS
                || (version == IP_VERSION && voter.socket().is_none())
            {
                return None;
            }
            voters.push((slot, voter));
        }
        let configuration = if rest.is_empty() {
            None
        } else if version == IP_VERSION {
            Some(JoinVoters::decode_v1(rest).ok()?)
        } else {
            Some(JoinVoters::decode(rest).ok()?)
        };
        if configuration
            .as_ref()
            .is_some_and(|group| group.members.iter().any(|peer| peer.slot == body[30]))
        {
            return None;
        }
        Some(Self {
            configuration,
            cluster: read_u128(&body[6..22]),
            operation_id,
            directory_revision,
            slot: body[30],
            storage_incarnation,
            endpoint,
            voters,
            disk_minted: false,
        })
    }
}

fn read_u128(bytes: &[u8]) -> u128 {
    let mut value = [0u8; 16];
    value.copy_from_slice(&bytes[..16]);
    u128::from_le_bytes(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use message_bus::DirectoryPeer;
    use std::net::SocketAddr;
    use tempfile::tempdir;

    fn record(members: usize) -> JoinRecord {
        JoinRecord {
            configuration: None,
            cluster: 0x00C0_FFEE,
            operation_id: 41,
            directory_revision: 42,
            slot: 3,
            storage_incarnation: StorageIncarnation::from(0xfeed_beef),
            endpoint: "[2001:db8::3]:18073".parse().expect("endpoint"),
            voters: (0..members)
                .map(|slot| {
                    (
                        u8::try_from(slot).expect("slot"),
                        SocketAddr::from(([10, 0, 0, u8::try_from(slot).expect("slot")], 18070))
                            .try_into()
                            .unwrap(),
                    )
                })
                .collect(),
            disk_minted: false,
        }
    }

    #[test]
    fn given_a_v1_record_when_reopened_should_retain_left_aligned_ipv4_addresses() {
        let mut bytes = b"RNJI\x01\x00".to_vec();
        bytes.extend_from_slice(&0x00C0_FFEEu128.to_le_bytes());
        bytes.extend_from_slice(&41u64.to_le_bytes());
        bytes.push(3);
        bytes.extend_from_slice(&0xfeed_beefu128.to_le_bytes());
        bytes.extend_from_slice(&[4, 10, 0, 0, 3]);
        bytes.extend_from_slice(&[0; 12]);
        bytes.extend_from_slice(&18073u16.to_le_bytes());
        bytes.extend_from_slice(&[1, 0, 4, 10, 0, 0, 1]);
        bytes.extend_from_slice(&[0; 12]);
        bytes.extend_from_slice(&18070u16.to_le_bytes());
        bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());

        let path = Path::new(JOIN_RECORD_FILE);
        let restored = JoinRecord::decode(&bytes, path).unwrap();
        assert_eq!(restored.directory_revision, 41);
        assert_eq!(restored.endpoint.to_string(), "10.0.0.3:18073");
        assert_eq!(restored.voters, [(0, "10.0.0.1:18070".parse().unwrap())]);
        assert_eq!(
            JoinRecord::decode(&restored.encode(), path).unwrap(),
            restored
        );

        bytes.truncate(bytes.len() - CHECKSUM_LEN);
        bytes.extend_from_slice(&4u64.to_le_bytes());
        bytes.extend_from_slice(&[1, 0]);
        bytes.extend_from_slice(&10u128.to_le_bytes());
        bytes.extend_from_slice(&[4, 10, 0, 0, 1]);
        bytes.extend_from_slice(&[0; 12]);
        bytes.extend_from_slice(&18070u16.to_le_bytes());
        bytes.push(1);
        bytes.extend_from_slice(&[7; 32]);
        let formation =
            br#"[{"name":"voter","ip":"10.0.0.1","replica_id":0,"ports":{"tcp_replica":18070}}]"#;
        bytes.extend_from_slice(formation);
        bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());
        let configured = JoinRecord::decode(&bytes, path).expect("v1 voter trailer");
        let group = configured.configuration.as_ref().unwrap();
        assert_eq!(group.epoch, 4);
        assert_eq!(group.formation, formation);
        assert_eq!(group.released_slots, 0);
        assert_eq!(
            group.members,
            [DirectoryPeer {
                slot: 0,
                storage_incarnation: StorageIncarnation::from(10),
                endpoint: restored.voters[0].1.clone(),
                certificate: Some([7; 32]),
            }]
        );
        assert_eq!(
            JoinRecord::decode(&configured.encode(), path).unwrap(),
            configured
        );
    }

    #[test]
    fn a_checksummed_future_join_record_reports_its_version() {
        let mut bytes = record(1).encode();
        let version = VERSION + 1;
        bytes[4..6].copy_from_slice(&version.to_le_bytes());
        bytes.truncate(bytes.len() - CHECKSUM_LEN);
        bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());
        assert!(matches!(
            JoinRecord::decode(&bytes, Path::new(JOIN_RECORD_FILE)),
            Err(JoinError::RecordVersion { version: found, .. }) if found == version
        ));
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

    #[test]
    fn given_a_configured_join_record_when_reopened_should_follow_the_ordered_voters_with_their_disks_and_pins()
     {
        let mut written = record(2);
        written.endpoint = "new.example:18073".parse().unwrap();
        written.voters[0].1 = "voter.example:18070".parse().unwrap();
        let voters = JoinVoters {
            released_slots: 1 << 2,
            formation: Vec::new(),
            epoch: 4,
            members: written
                .voters
                .iter()
                .rev()
                .cloned()
                .map(|(slot, endpoint)| DirectoryPeer {
                    slot,
                    endpoint,
                    storage_incarnation: StorageIncarnation::from(10 + u128::from(slot)),
                    certificate: Some([slot; 32]),
                })
                .collect(),
        };
        written.configuration = Some(voters);
        let reopened = JoinRecord::decode(&written.encode(), Path::new(JOIN_RECORD_FILE))
            .expect("valid join record");
        let group = reopened
            .learner_configuration()
            .expect("valid voters")
            .expect("dynamic group");
        assert_eq!(group.members().nodes(), &[1, 0]);
        assert_eq!(u64::from(group.epoch()), 4);
        assert_eq!(reopened, written);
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
