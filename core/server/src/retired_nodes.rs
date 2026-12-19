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

use crate::storage_identity::publish_file;
use compio::io::AsyncReadAtExt;
use iggy_common::{StorageIncarnation, calculate_checksum};
use metadata::stm::cluster::ClusterState;
use server_common::fatal::NoteDescriptorExhaustion;
use shard::{node_bit, nodes_in};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use thiserror::Error;

const RETIRED_NODES_FILE: &str = "retired.nodes";
const RETIRED_NODES_TEMPORARY_FILE: &str = "retired.nodes.tmp";
/// "RTND".
const MAGIC: u32 = 0x5254_4E44;
/// A slot bitmask only, as every release before identity-bound retirement wrote it.
const STATIC_VERSION: u16 = 1;
/// The slot bitmask, then each retired disk by slot and storage incarnation (up to 255).
const IDENTITY_VERSION: u16 = 2;
/// The slot bitmask, then a `u32` count and each retired disk by slot and storage incarnation.
const EXTENDED_IDENTITY_VERSION: u16 = 3;
/// Magic, version and slot bitmask.
const HEAD_LEN: usize = 4 + 2 + 4;
const CHECKSUM_LEN: usize = 8;
/// Magic, version, slot bitmask and checksum.
const STATIC_LEN: usize = HEAD_LEN + CHECKSUM_LEN;
/// Slot and storage incarnation.
const IDENTITY_LEN: usize = 1 + 16;
const MAX_COMPACT_IDENTITIES: usize = u8::MAX as usize;
const MAX_IDENTITIES: usize = 65_536;
const MAX_RECORD_LEN: usize = STATIC_LEN + 4 + MAX_IDENTITIES * IDENTITY_LEN;

/// Why the voters that this node retired as lost cannot be read, checked or
/// written.
#[derive(Debug, Error)]
pub enum RetiredNodesError {
    /// The record would list more retired disks than the bounded format holds.
    #[error("the retired voter record cannot hold more than {MAX_IDENTITIES} disk identities")]
    TooManyIdentities,
    /// Opening, reading or publishing `retired.nodes` failed.
    #[error("cannot read or write the retired voters at {path}: {source}")]
    Io {
        /// The `retired.nodes` file.
        path: PathBuf,
        /// What the operating system reported.
        #[source]
        source: std::io::Error,
    },
    /// `retired.nodes` has a length out of range, or does not decode or
    /// verify.
    #[error(
        "the retired voters at {path} do not verify. Boot is refused, as this node could \
         accept a voter whose old disk it retired. Restore the file from a backup of this node"
    )]
    Corrupt {
        /// The `retired.nodes` file.
        path: PathBuf,
    },
}

/// The voters this node retired as lost.
///
/// A static fence refuses its slot whatever disk holds it, as the static
/// roster binds no disk to a slot. An empty restart of that slot lifts it. A
/// retired disk refuses its slot only while the cluster still names that disk
/// there, and no restart lifts it: only another disk taking the slot does.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RetiredVoters {
    static_fences: u32,
    disks: Vec<RetiredDisk>,
}

/// A disk this node retired as lost, at the slot it held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct RetiredDisk {
    pub slot: u8,
    pub incarnation: StorageIncarnation,
}

impl RetiredVoters {
    #[cfg(test)]
    #[must_use]
    pub const fn static_fences(&self) -> u32 {
        self.static_fences
    }

    #[cfg(test)]
    #[must_use]
    pub fn disks(&self) -> &[RetiredDisk] {
        &self.disks
    }

    /// The slots this node refuses, given the disk the cluster names at each
    /// slot in `occupants`.
    #[must_use]
    pub fn enforced(&self, occupants: &[(u8, StorageIncarnation)]) -> u32 {
        self.disks
            .iter()
            .filter(|retired| occupants.contains(&(retired.slot, retired.incarnation)))
            .fold(self.static_fences, |mask, retired| {
                mask | node_bit(retired.slot)
            })
    }

    /// These retirements after the slots in `retire` were retired and those in
    /// `restore` restarted empty. A retired slot whose disk `occupants` names
    /// retires that disk, any other fences the slot. An empty restart lifts a
    /// static fence only.
    #[must_use]
    pub fn apply(&self, retire: u32, restore: u32, occupants: &[(u8, StorageIncarnation)]) -> Self {
        let mut next = self.clone();
        for slot in nodes_in(retire) {
            match occupant(occupants, slot) {
                Some(incarnation) => next.retire_disk(RetiredDisk { slot, incarnation }),
                None => next.static_fences |= node_bit(slot),
            }
        }
        next.static_fences &= !restore;
        next
    }

    /// Bind each static fence of the roster's `roster` slots to the disk the
    /// cluster bound there, as a dynamic configuration first names disks.
    /// Returns the result and the slots whose disk is unknown, which stay
    /// fenced until the static recovery of that slot ends.
    #[must_use]
    pub fn resolve(&self, roster: u8, occupants: &[(u8, StorageIncarnation)]) -> (Self, u32) {
        let mut next = self.clone();
        let mut blocked = 0;
        for slot in nodes_in(self.static_fences) {
            match occupant(occupants, slot).filter(|_| slot < roster) {
                Some(incarnation) => {
                    next.static_fences &= !node_bit(slot);
                    next.retire_disk(RetiredDisk { slot, incarnation });
                }
                None => blocked |= node_bit(slot),
            }
        }
        (next, blocked)
    }

    fn retire_disk(&mut self, disk: RetiredDisk) {
        if let Err(position) = self.disks.binary_search(&disk) {
            self.disks.insert(position, disk);
        }
    }

    fn encode(&self) -> Result<Vec<u8>, RetiredNodesError> {
        if self.disks.len() > MAX_IDENTITIES {
            return Err(RetiredNodesError::TooManyIdentities);
        }
        let version = if self.disks.is_empty() {
            STATIC_VERSION
        } else if self.disks.len() <= MAX_COMPACT_IDENTITIES {
            IDENTITY_VERSION
        } else {
            EXTENDED_IDENTITY_VERSION
        };
        let count_len = match version {
            STATIC_VERSION => 0,
            IDENTITY_VERSION => 1,
            _ => 4,
        };
        let mut bytes =
            Vec::with_capacity(STATIC_LEN + count_len + self.disks.len() * IDENTITY_LEN);
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.extend_from_slice(&self.static_fences.to_le_bytes());
        match version {
            IDENTITY_VERSION => {
                let count = u8::try_from(self.disks.len())
                    .map_err(|_| RetiredNodesError::TooManyIdentities)?;
                bytes.push(count);
            }
            EXTENDED_IDENTITY_VERSION => {
                let count = u32::try_from(self.disks.len())
                    .map_err(|_| RetiredNodesError::TooManyIdentities)?;
                bytes.extend_from_slice(&count.to_le_bytes());
            }
            _ => {}
        }
        for disk in &self.disks {
            bytes.push(disk.slot);
            bytes.extend_from_slice(&u128::from(disk.incarnation).to_le_bytes());
        }
        let checksum = calculate_checksum(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (body, checksum) = bytes.split_at_checked(bytes.len().checked_sub(CHECKSUM_LEN)?)?;
        if body.get(0..4)? != MAGIC.to_le_bytes()
            || checksum != calculate_checksum(body).to_le_bytes()
        {
            return None;
        }
        let version = u16::from_le_bytes(body.get(4..6)?.try_into().ok()?);
        let static_fences = u32::from_le_bytes(body.get(6..HEAD_LEN)?.try_into().ok()?);
        let disks = match version {
            STATIC_VERSION if body.len() == HEAD_LEN => Vec::new(),
            IDENTITY_VERSION => {
                let count = usize::from(*body.get(HEAD_LEN)?);
                Self::decode_disks(body.get(HEAD_LEN + 1..)?, count)?
            }
            EXTENDED_IDENTITY_VERSION => {
                let count = usize::try_from(u32::from_le_bytes(
                    body.get(HEAD_LEN..HEAD_LEN + 4)?.try_into().ok()?,
                ))
                .ok()?;
                if count > MAX_IDENTITIES {
                    return None;
                }
                Self::decode_disks(body.get(HEAD_LEN + 4..)?, count)?
            }
            _ => return None,
        };
        Some(Self {
            static_fences,
            disks,
        })
    }

    fn decode_disks(entries: &[u8], count: usize) -> Option<Vec<RetiredDisk>> {
        if entries.len() != count.checked_mul(IDENTITY_LEN)? {
            return None;
        }
        let mut disks = Vec::with_capacity(count);
        for entry in entries.as_chunks::<IDENTITY_LEN>().0 {
            let disk = RetiredDisk {
                slot: entry[0],
                incarnation: StorageIncarnation::from(u128::from_le_bytes(
                    entry[1..].try_into().ok()?,
                )),
            };
            if disk.slot >= 32
                || !disk.incarnation.is_bound()
                || disks.last().is_some_and(|last| last >= &disk)
            {
                return None;
            }
            disks.push(disk);
        }
        Some(disks)
    }
}

/// The disk the cluster names at each slot, empty while the static roster
/// holds the metadata votes: there no disk is bound to a slot.
#[must_use]
pub(crate) fn disk_occupants(cluster: &ClusterState) -> Vec<(u8, StorageIncarnation)> {
    let Some(configuration) = cluster.metadata_configuration() else {
        return Vec::new();
    };
    let mut occupants: Vec<(u8, StorageIncarnation)> = configuration
        .members
        .iter()
        .copied()
        .zip(configuration.incarnations.iter().copied())
        .chain(
            cluster
                .bound_nodes()
                .map(|admission| (admission.slot.get(), admission.bound_incarnation)),
        )
        .chain(
            (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX)).filter_map(|slot| {
                cluster
                    .static_binding(slot)
                    .map(|incarnation| (slot, incarnation))
            }),
        )
        .filter(|(_, incarnation)| incarnation.is_bound())
        .collect();
    occupants.sort_by_key(|(slot, _)| *slot);
    occupants.dedup_by_key(|(slot, _)| *slot);
    occupants
}

/// The voters this node retired as lost, none without a file.
///
/// # Errors
/// A present file that does not verify refuses boot.
pub(crate) async fn load(directory: &Path) -> Result<RetiredVoters, RetiredNodesError> {
    let path = directory.join(RETIRED_NODES_FILE);
    let io_error = |source| RetiredNodesError::Io {
        path: path.clone(),
        source,
    };
    let file = match compio::fs::File::open(&path)
        .await
        .note_descriptor_exhaustion(|| format!("opening {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(RetiredVoters::default()),
        Err(error) => return Err(io_error(error)),
    };
    let length = file.metadata().await.map_err(io_error)?.len();
    let Some(length) = usize::try_from(length)
        .ok()
        .filter(|length| (STATIC_LEN..=MAX_RECORD_LEN).contains(length))
    else {
        return Err(RetiredNodesError::Corrupt { path });
    };
    let (result, bytes) = file.read_exact_at(vec![0; length], 0).await.into();
    result.map_err(io_error)?;
    RetiredVoters::decode(&bytes).ok_or(RetiredNodesError::Corrupt { path })
}

/// [`load`] without an await, for a caller that must not interleave with a
/// writer between reading the file and acting on it.
///
/// # Errors
/// A present file that does not verify, or an I/O error reading it.
pub(crate) fn load_blocking(directory: &Path) -> Result<RetiredVoters, RetiredNodesError> {
    let path = directory.join(RETIRED_NODES_FILE);
    match std::fs::File::open(&path) {
        Ok(file) => {
            let mut bytes = Vec::new();
            let _count = file
                .take((MAX_RECORD_LEN + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(|source| RetiredNodesError::Io {
                    path: path.clone(),
                    source,
                })?;
            RetiredVoters::decode(&bytes).ok_or(RetiredNodesError::Corrupt { path })
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(RetiredVoters::default()),
        Err(source) => Err(RetiredNodesError::Io { path, source }),
    }
}

/// Durably replace the voters this node retired as lost with `retired`. A set
/// with no retired disk keeps the format every earlier release reads.
///
/// # Errors
/// An I/O error while publishing the file. The previous file then stands.
pub(crate) async fn record(
    directory: &Path,
    retired: &RetiredVoters,
) -> Result<(), RetiredNodesError> {
    publish_file(
        directory,
        RETIRED_NODES_FILE,
        RETIRED_NODES_TEMPORARY_FILE,
        retired.encode()?,
    )
    .await
    .map_err(|source| RetiredNodesError::Io {
        path: directory.join(RETIRED_NODES_FILE),
        source,
    })
}

fn occupant(occupants: &[(u8, StorageIncarnation)], slot: u8) -> Option<StorageIncarnation> {
    occupants
        .iter()
        .find(|(occupied, _)| *occupied == slot)
        .map(|(_, incarnation)| *incarnation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn given_more_than_255_retired_disks_when_encoding_and_decoding_should_preserve_all_fences() {
        let mut voters = RetiredVoters::default().apply(node_bit(0), 0, &[]);
        for incarnation in 1..=512usize {
            let owners = [(1, disk(incarnation as u128))];
            voters = voters.apply(node_bit(1), 0, &owners);
            // Duplicate retirements of the same identity stay deduplicated.
            voters = voters.apply(node_bit(1), 0, &owners);
            if incarnation == MAX_COMPACT_IDENTITIES {
                let bytes = voters.encode().expect("255 uses compact v2");
                assert_eq!(bytes[4..6], IDENTITY_VERSION.to_le_bytes());
                assert_eq!(RetiredVoters::decode(&bytes), Some(voters.clone()));
            }
            if incarnation == MAX_COMPACT_IDENTITIES + 1 {
                let bytes = voters.encode().expect("256 upgrades to extended v3");
                assert_eq!(bytes[4..6], EXTENDED_IDENTITY_VERSION.to_le_bytes());
                assert_eq!(RetiredVoters::decode(&bytes), Some(voters.clone()));
            }
        }
        assert_eq!(voters.disks().len(), 512);
        let bytes = voters.encode().expect("512 encodes in v3");
        let restored = RetiredVoters::decode(&bytes).expect("512 decodes");
        assert_eq!(restored, voters);
        assert_eq!(
            restored.enforced(&[(1, disk(1))]),
            node_bit(0) | node_bit(1)
        );
        assert_eq!(
            restored.enforced(&[(1, disk(512))]),
            node_bit(0) | node_bit(1)
        );
        // Truncated v3 is rejected.
        assert_eq!(RetiredVoters::decode(&bytes[..bytes.len() - 1]), None);
        // Oversized count above MAX_IDENTITIES is rejected even with valid checksum.
        let mut bad = Vec::new();
        bad.extend_from_slice(&MAGIC.to_le_bytes());
        bad.extend_from_slice(&EXTENDED_IDENTITY_VERSION.to_le_bytes());
        bad.extend_from_slice(&0u32.to_le_bytes());
        bad.extend_from_slice(&(u32::try_from(MAX_IDENTITIES + 1).unwrap()).to_le_bytes());
        let checksum = calculate_checksum(&bad);
        bad.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(RetiredVoters::decode(&bad), None);
    }

    #[test]
    fn given_corrupt_disk_identities_when_decoding_should_reject_even_a_matching_checksum() {
        let old = RetiredDisk {
            slot: 1,
            incarnation: disk(1),
        };
        for other in [
            old,
            RetiredDisk { slot: 0, ..old },
            RetiredDisk { slot: 32, ..old },
            RetiredDisk {
                slot: 2,
                incarnation: StorageIncarnation::UNBOUND,
            },
        ] {
            let record = RetiredVoters {
                static_fences: 0,
                disks: vec![old, other],
            };
            let bytes = record.encode().unwrap();
            assert!(RetiredVoters::decode(&bytes).is_none());
        }
    }

    #[compio::test]
    async fn given_a_reused_slot_when_the_identity_count_exceeds_255_should_preserve_every_durable_fence()
     {
        let directory = tempdir().unwrap();
        let mut voters = RetiredVoters::default();
        for incarnation in 1..=260usize {
            let owners = [(1, disk(incarnation as u128))];
            voters = voters.apply(node_bit(1), 0, &owners);
            if matches!(incarnation, 33 | 255 | 256 | 260) {
                record(directory.path(), &voters).await.unwrap();
                assert_eq!(load(directory.path()).await.unwrap(), voters);
            }
        }
        let restored = load_blocking(directory.path()).unwrap();
        assert_eq!(restored, voters);
        assert_eq!(restored.enforced(&[(1, disk(1))]), node_bit(1));
        assert_eq!(restored.enforced(&[(1, disk(260))]), node_bit(1));
    }

    #[compio::test]
    async fn given_no_file_when_loading_should_retire_nothing() {
        let directory = tempdir().expect("temporary directory");

        assert_eq!(
            load(directory.path()).await.expect("readable"),
            RetiredVoters::default()
        );
    }

    #[compio::test]
    async fn given_a_recorded_set_when_replaced_and_loaded_should_return_the_last_one() {
        let directory = tempdir().expect("temporary directory");
        let first = RetiredVoters::default().apply(1 << 2, 0, &[]);
        let second =
            first
                .apply(1 << 4, 0, &[(31, disk(0x31))])
                .apply(1 << 31, 0, &[(31, disk(0x31))]);

        record(directory.path(), &first).await.expect("recorded");
        record(directory.path(), &second).await.expect("replaced");

        assert_eq!(load(directory.path()).await.expect("readable"), second);
        assert_eq!(load_blocking(directory.path()).expect("readable"), second);
        assert!(!directory.path().join(RETIRED_NODES_TEMPORARY_FILE).exists());
    }

    #[compio::test]
    async fn given_a_static_mask_when_recording_should_keep_the_format_earlier_releases_read() {
        let directory = tempdir().expect("temporary directory");
        record(
            directory.path(),
            &RetiredVoters::default().apply(1 << 2, 0, &[]),
        )
        .await
        .expect("recorded");
        let bytes = std::fs::read(directory.path().join(RETIRED_NODES_FILE)).expect("written");

        assert_eq!(bytes.len(), STATIC_LEN);
        assert_eq!(bytes[4..6], STATIC_VERSION.to_le_bytes());
        assert_eq!(bytes[6..10], (1u32 << 2).to_le_bytes());
    }

    #[compio::test]
    async fn given_a_damaged_file_when_loading_should_refuse_boot() {
        let directory = tempdir().expect("temporary directory");
        record(
            directory.path(),
            &RetiredVoters::default().apply(1 << 7, 0, &[(7, disk(0x07))]),
        )
        .await
        .expect("recorded");
        let path = directory.path().join(RETIRED_NODES_FILE);
        let mut bytes = std::fs::read(&path).expect("written");
        bytes[12] ^= 1;
        std::fs::write(&path, bytes).expect("damaged");

        assert!(matches!(
            load(directory.path()).await,
            Err(RetiredNodesError::Corrupt { .. })
        ));
    }

    #[test]
    fn given_a_static_mask_when_the_first_dynamic_configuration_names_disks_should_bind_known_slots_and_block_the_rest()
     {
        let static_mask = RetiredVoters::default().apply((1 << 0) | (1 << 2), 0, &[]);
        let occupants = [(0, disk(0x10)), (7, disk(0x17)), (31, disk(0x1f))];

        let (resolved, blocked) = static_mask.resolve(3, &occupants);

        assert_eq!(resolved.static_fences(), 1 << 2);
        assert_eq!(
            resolved.disks(),
            &[RetiredDisk {
                slot: 0,
                incarnation: disk(0x10),
            }]
        );
        assert_eq!(blocked, 1 << 2, "slot 2 has no known disk and stays fenced");
        assert_eq!(resolved.enforced(&occupants), (1 << 0) | (1 << 2));
    }

    #[test]
    fn given_a_retired_disk_when_another_disk_takes_its_slot_or_the_old_one_reappears_should_refuse_only_the_old_one()
     {
        let before = [(0, disk(0x10)), (7, disk(0x17)), (31, disk(0x1f))];
        let retired = RetiredVoters::default().apply(1 << 7, 0, &before);
        assert_eq!(retired.enforced(&before), 1 << 7);

        let restarted_empty = retired.apply(0, 1 << 7, &before);
        assert_eq!(
            restarted_empty.enforced(&before),
            1 << 7,
            "an empty restart must not clear the retirement of a disk the cluster still names"
        );

        let replaced = [(0, disk(0x10)), (7, disk(0x27)), (31, disk(0x1f))];
        assert_eq!(
            restarted_empty.enforced(&replaced),
            0,
            "a new disk at the slot is not the retired one"
        );
        assert_eq!(
            restarted_empty.apply(0, 1 << 7, &replaced).disks(),
            &[RetiredDisk {
                slot: 7,
                incarnation: disk(0x17),
            }],
            "the old disk stays retired in case it reappears"
        );
        assert_eq!(
            restarted_empty.enforced(&before),
            1 << 7,
            "the old disk reappearing at its slot is refused again"
        );
    }

    #[test]
    fn given_static_retirements_when_a_node_restarts_empty_should_lift_its_fence() {
        let retired = RetiredVoters::default().apply((1 << 1) | (1 << 2), 0, &[]);

        let lifted = retired.apply(0, 1 << 2, &[]);

        assert_eq!(lifted.static_fences(), 1 << 1);
        assert_eq!(lifted.enforced(&[]), 1 << 1);
    }

    #[compio::test]
    async fn given_an_interrupted_publication_when_loading_should_keep_the_last_complete_record() {
        let directory = tempdir().expect("temporary directory");
        let temporary = directory.path().join(RETIRED_NODES_TEMPORARY_FILE);
        std::fs::write(&temporary, [0xAB; 7]).expect("torn first publication");
        assert_eq!(
            load(directory.path()).await.expect("readable"),
            RetiredVoters::default(),
            "a first publication that never renamed retires nothing"
        );

        let first = RetiredVoters::default().apply(1 << 7, 0, &[(7, disk(0x17))]);
        record(directory.path(), &first).await.expect("recorded");
        let second = first.apply(1 << 9, 0, &[(9, disk(0x19))]);
        let torn = second.encode().expect("encodes");
        std::fs::write(&temporary, &torn[..torn.len() / 2]).expect("torn replacement");

        assert_eq!(load(directory.path()).await.expect("readable"), first);
        assert_eq!(load_blocking(directory.path()).expect("readable"), first);
        record(directory.path(), &second).await.expect("replaced");
        assert_eq!(load(directory.path()).await.expect("readable"), second);
        assert!(!temporary.exists());
    }

    #[compio::test]
    async fn given_records_of_earlier_releases_when_loading_and_recording_should_keep_every_fence()
    {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join(RETIRED_NODES_FILE);
        let mut static_record = b"DNTR\x01\x00".to_vec();
        static_record.extend_from_slice(&(1u32 << 2).to_le_bytes());
        let checksum = calculate_checksum(&static_record);
        static_record.extend_from_slice(&checksum.to_le_bytes());
        std::fs::write(&path, &static_record).expect("static mask of an earlier release");
        assert_eq!(
            load(directory.path()).await.expect("readable"),
            RetiredVoters::default().apply(1 << 2, 0, &[])
        );

        let mut compact = b"DNTR\x02\x00".to_vec();
        compact.extend_from_slice(&0u32.to_le_bytes());
        compact.push(2);
        for (slot, incarnation) in [(7u8, 0x17u128), (31, 0x1f)] {
            compact.push(slot);
            compact.extend_from_slice(&incarnation.to_le_bytes());
        }
        let compact_checksum = calculate_checksum(&compact);
        compact.extend_from_slice(&compact_checksum.to_le_bytes());
        std::fs::write(&path, &compact).expect("compact record of an earlier release");
        let loaded = load(directory.path()).await.expect("readable");
        let old = [(7, disk(0x17)), (31, disk(0x1f))];
        assert_eq!(loaded.enforced(&old), (1 << 7) | (1 << 31));

        let current = [(0, disk(0x10)), (7, disk(0x27))];
        let kept = loaded.apply(0, 1 << 7, &current);
        record(directory.path(), &kept).await.expect("recorded");
        let restored = load(directory.path()).await.expect("readable");
        assert_eq!(
            restored.enforced(&old),
            (1 << 7) | (1 << 31),
            "a roster that no longer names a retired disk does not prune its fence"
        );
        assert_eq!(restored.enforced(&current), 0);
        assert_eq!(
            std::fs::read(&path).expect("written")[4..6],
            IDENTITY_VERSION.to_le_bytes(),
            "up to 255 disks stay in the layout earlier releases read"
        );
    }

    #[test]
    fn given_each_record_when_a_release_reading_layouts_1_and_2_loads_it_should_read_every_fence_up_to_255_disks_and_refuse_more()
     {
        let static_only = RetiredVoters::default().apply(node_bit(2), 0, &[]);
        assert_eq!(
            released_read(&static_only.encode().expect("encodes")),
            Some(static_only.clone())
        );
        let mut voters = static_only;
        for incarnation in 1..=256u128 {
            voters = voters.apply(node_bit(1), 0, &[(1, disk(incarnation))]);
            let bytes = voters.encode().expect("encodes");
            if voters.disks().len() <= MAX_COMPACT_IDENTITIES {
                assert_eq!(
                    released_read(&bytes),
                    Some(voters.clone()),
                    "{incarnation} disks stay in a layout earlier releases read"
                );
            } else {
                assert_eq!(bytes[4..6], EXTENDED_IDENTITY_VERSION.to_le_bytes());
                assert_eq!(
                    released_read(&bytes),
                    None,
                    "an earlier release refuses boot on the record rather than drop a fence"
                );
                assert_eq!(RetiredVoters::decode(&bytes), Some(voters.clone()));
            }
        }

        let bytes = voters.encode().expect("encodes");
        let mut as_compact = bytes[..bytes.len() - CHECKSUM_LEN].to_vec();
        as_compact[4..6].copy_from_slice(&IDENTITY_VERSION.to_le_bytes());
        let checksum = calculate_checksum(&as_compact);
        as_compact.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            RetiredVoters::decode(&as_compact),
            None,
            "the extended count never reads as a shorter compact list"
        );
        assert_eq!(released_read(&as_compact), None);
    }

    #[compio::test]
    async fn given_a_torn_or_zero_filled_record_when_loading_should_refuse_boot_rather_than_retire_fewer_disks()
     {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join(RETIRED_NODES_FILE);
        let static_only = RetiredVoters::default().apply(node_bit(2), 0, &[]);
        let compact = static_only.apply(
            node_bit(7) | node_bit(9),
            0,
            &[(7, disk(0x17)), (9, disk(0x19))],
        );
        let mut extended = compact.clone();
        for incarnation in 1..=256u128 {
            extended = extended.apply(node_bit(1), 0, &[(1, disk(incarnation))]);
        }

        for (layout, voters) in [(1, static_only), (2, compact), (3, extended)] {
            record(directory.path(), &voters).await.expect("recorded");
            let whole = std::fs::read(&path).expect("written");
            assert_eq!(whole[4..6], u16::to_le_bytes(layout));
            assert_eq!(load(directory.path()).await.expect("readable"), voters);

            let half = whole.len() / 2;
            let mut zero_filled = whole.clone();
            zero_filled[half..].fill(0);
            let damaged = [
                0,
                1,
                HEAD_LEN,
                STATIC_LEN - 1,
                STATIC_LEN,
                half,
                whole.len() - CHECKSUM_LEN,
                whole.len() - 1,
            ]
            .into_iter()
            .filter(|length| *length < whole.len())
            .map(|length| whole[..length].to_vec())
            .chain([zero_filled, vec![0; whole.len()]]);
            for bytes in damaged {
                std::fs::write(&path, &bytes).expect("damaged");
                assert!(
                    matches!(
                        load(directory.path()).await,
                        Err(RetiredNodesError::Corrupt { .. })
                    ),
                    "layout {layout}, {} of {} bytes",
                    bytes.len(),
                    whole.len()
                );
                assert!(
                    matches!(
                        load_blocking(directory.path()),
                        Err(RetiredNodesError::Corrupt { .. })
                    ),
                    "layout {layout}, {} of {} bytes",
                    bytes.len(),
                    whole.len()
                );
            }
        }
    }

    fn disk(incarnation: u128) -> StorageIncarnation {
        StorageIncarnation::from(incarnation)
    }

    /// The load of every release before layout 3, as it shipped, with literal magic and layouts.
    fn released_read(bytes: &[u8]) -> Option<RetiredVoters> {
        const RELEASED_MAX_LEN: usize = STATIC_LEN + 1 + u8::MAX as usize * IDENTITY_LEN;
        if !(STATIC_LEN..=RELEASED_MAX_LEN).contains(&bytes.len()) {
            return None;
        }
        let (body, checksum) = bytes.split_at_checked(bytes.len().checked_sub(CHECKSUM_LEN)?)?;
        if body.get(0..4)? != b"DNTR" || checksum != calculate_checksum(body).to_le_bytes() {
            return None;
        }
        let version = u16::from_le_bytes(body.get(4..6)?.try_into().ok()?);
        let static_fences = u32::from_le_bytes(body.get(6..HEAD_LEN)?.try_into().ok()?);
        let disks = match version {
            1 if body.len() == HEAD_LEN => Vec::new(),
            2 => {
                let count = usize::from(*body.get(HEAD_LEN)?);
                let entries = body.get(HEAD_LEN + 1..)?;
                if entries.len() != count * IDENTITY_LEN {
                    return None;
                }
                entries
                    .as_chunks::<IDENTITY_LEN>()
                    .0
                    .iter()
                    .map(|entry| {
                        Some(RetiredDisk {
                            slot: entry[0],
                            incarnation: StorageIncarnation::from(u128::from_le_bytes(
                                entry.get(1..)?.try_into().ok()?,
                            )),
                        })
                    })
                    .collect::<Option<Vec<_>>>()?
            }
            _ => return None,
        };
        Some(RetiredVoters {
            static_fences,
            disks,
        })
    }
}
