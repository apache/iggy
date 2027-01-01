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

use super::{
    ConsumerOffsetsWire, RETRY_CHECKPOINT_BYTES_MAX, RETRY_CHECKPOINT_MAGIC,
    RETRY_CHECKPOINT_PREFIX, RETRY_CHECKPOINT_SUFFIX, checked_retry_table, retry_checkpoint_bytes,
    write_scratch_file,
};
use crate::peer_manifests::{PEER_MANIFEST_MACHINE, PeerManifests};
use crate::release_activation::{PartitionReleaseFloor, release_part};
use crate::state_machine::StateMachines;
use crate::{IggyPartition, WalStorage};
use consensus::le_cursor::{LeCursor, Truncated, split_verified_trailer};
use iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest;
use iggy_object_store::{ObjectPrefix, PartitionManifest};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::disk_io::DiskIo;
use std::path::{Path, PathBuf};

const RETRY_CHECKPOINT_TEMP_SUFFIX: &str = ".checkpoint.tmp";

/// What a restart restores from a receipt checkpoint besides its machine state.
#[derive(Debug, Default)]
pub struct ReceiptCheckpoint {
    /// The committed message frontier the receipt records.
    pub frontier: ReceiptFrontier,
    /// The consumer group retirement catalog, `None` without one.
    pub owner_retirement: Option<RetireConsumerGroupOwnersRequest>,
}

/// The committed message frontier recorded in a receipt at a specific WAL op.
/// Legacy local receipts omitted both fields, including after committing messages.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReceiptFrontier {
    next_offset: u64,
    prepare_checksum: Option<u128>,
    peer_manifest: Option<(ObjectPrefix, u64)>,
    peer_rewound_end: Option<u64>,
}

impl ReceiptFrontier {
    fn from_wire(wire: &ConsumerOffsetsWire, peer: Option<&PeerManifests>) -> Self {
        Self {
            next_offset: wire.next_offset,
            prepare_checksum: wire.prepare_checksum,
            peer_manifest: peer
                .and_then(PeerManifests::applied)
                .map(|manifest| (manifest.prefix, peer_next_offset(manifest))),
            peer_rewound_end: peer.and_then(PeerManifests::rewound_end),
        }
    }

    /// Frontier of the peer manifest restored from this same receipt snapshot.
    #[must_use]
    pub const fn peer_manifest(&self) -> Option<(ObjectPrefix, u64)> {
        self.peer_manifest
    }

    /// [`PeerManifests::rewound_end`] in this same receipt snapshot.
    #[must_use]
    pub const fn peer_rewound_end(&self) -> Option<u64> {
        self.peer_rewound_end
    }

    /// A bound receipt proves an intentional zero. Older transfers could also
    /// record a nonzero frontier before local writers populated this field.
    ///
    /// # Errors
    /// The receipt and WAL name different prepares at the checkpoint.
    pub fn confirmed(self, wal_checksum: Option<u128>) -> std::io::Result<Option<u64>> {
        if let Some(checksum) = self.prepare_checksum {
            if Some(checksum) != wal_checksum {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "receipt checkpoint prepare checksum differs from the WAL",
                ));
            }
            return Ok(Some(self.next_offset));
        }
        Ok((self.next_offset > 0).then_some(self.next_offset))
    }
}

fn peer_next_offset(manifest: &PartitionManifest) -> u64 {
    manifest.floor.map_or(0, |floor| floor.saturating_add(1))
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The applied message frontier for both a receipt and a state transfer.
    /// A shadow can poll a newer peer manifest before this group commits it.
    pub(super) fn snapshot_message_frontier(&self, through_op: u64) -> u64 {
        if self.peer_log().is_some() {
            return self.committed_peer_manifest().map_or(0, peer_next_offset);
        }
        let frontier = self.offset_frontier();
        let Some(next) = through_op.checked_add(1) else {
            return frontier;
        };
        let Some((_, entry)) = self
            .log
            .journal()
            .inner
            .lowest_resident_send_in(next..=u64::MAX)
        else {
            return frontier;
        };
        let Ok(Some(batch)) = crate::iggy_partition::materialization_batch_meta(&entry, None)
        else {
            return frontier;
        };
        frontier.min(batch.base_offset)
    }

    /// WAL frontier below which a simulator check cannot require individual prepares.
    #[cfg(feature = "simulator")]
    #[must_use]
    pub fn simulated_checkpoint_op(&self) -> u64 {
        self.persistence
            .as_ref()
            .map_or(0, |wal| wal.checkpoint_op())
    }

    /// Inspect the active checkpoint without submitting reads to the simulated disk.
    ///
    /// # Errors
    /// Rejects stale or corrupt receipts. Only op zero may lack a checkpoint.
    #[cfg(feature = "simulator")]
    pub fn check_simulated_receipts(
        &self,
        read: impl FnOnce(&Path) -> Option<Vec<u8>>,
    ) -> std::io::Result<()> {
        let through = self.simulated_checkpoint_op();
        if through == 0 && self.partition_dir.is_none() {
            return Ok(());
        }
        let path = self.retry_checkpoint_path(through)?;
        let bytes = match read(&path) {
            Some(bytes) => bytes,
            None if through == 0 => return Ok(()),
            None => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    path.display().to_string(),
                ));
            }
        };
        let wire = decode_retry_checkpoint(
            &bytes,
            self.consensus().group(),
            self.created_revision(),
            through,
        )?;
        let _table =
            checked_retry_table(&wire, through, self.dedup().capacity()).map_err(|error| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
            })?;
        if through == self.consensus().commit_min()
            && wire.dedup != self.dedup().watermarks_sorted()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stale checkpoint receipts",
            ));
        }
        Ok(())
    }

    pub(crate) fn retry_checkpoint_path(&self, through_op: u64) -> std::io::Result<PathBuf> {
        let directory = self.partition_dir.as_ref().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "receipt checkpoint requires a partition directory",
            )
        })?;
        Ok(Path::new(directory)
            .join(format!("prepares-{}", self.created_revision()))
            .join(format!(
                "{RETRY_CHECKPOINT_PREFIX}{through_op}{RETRY_CHECKPOINT_SUFFIX}"
            )))
    }

    pub(crate) async fn persist_retry_checkpoint(
        &self,
        through_op: u64,
    ) -> std::io::Result<PathBuf> {
        let bytes = self.encode_retry_checkpoint(through_op)?;
        let path = self.retry_checkpoint_path(through_op)?;
        write_retry_checkpoint(&self.storage(), &path, bytes).await?;
        Ok(path)
    }

    /// The receipt table answers retries of every op through `through_op`, so
    /// it is captured while the applied frontier is exactly there.
    pub(crate) fn encode_retry_checkpoint(&self, through_op: u64) -> std::io::Result<Vec<u8>> {
        if through_op != self.consensus().commit_min() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "receipt frontier differs from the applied frontier",
            ));
        }
        let wire = ConsumerOffsetsWire {
            next_offset: self.snapshot_message_frontier(through_op),
            prepare_checksum: self.committed_prepare_checksum(through_op),
            dedup_capacity: self.dedup().capacity(),
            required_metadata_frontier: self.required_metadata_frontier,
            dedup: self.dedup().watermarks_sorted(),
            owners: self.consumer_group_owners.values().copied().collect(),
            history_transition: self.history_transition,
            owner_retirement: self.owner_retirement.clone(),
            retirement_paid_through: self.retirement_paid_through,
            producers: self.producer_entries(),
            machines: self
                .machines_snapshot_at(through_op)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?,
            ..Default::default()
        };
        Ok(retry_checkpoint_bytes(
            self.consensus().group(),
            self.created_revision(),
            through_op,
            &wire,
        ))
    }

    /// Restore the receipt artifact referenced by the WAL before mutating segment files.
    ///
    /// # Errors
    /// Returns an error for missing, corrupt, or incompatible retry protection.
    pub async fn restore_retry_checkpoint(&mut self, through_op: u64) -> std::io::Result<()> {
        self.restore_retry_checkpoint_frontier(through_op)
            .await
            .map(|_| ())
    }

    /// Restore receipts before the partition has attached its recovered WAL.
    ///
    /// # Errors
    /// As [`Self::restore_retry_checkpoint`].
    pub async fn restore_retry_checkpoint_with_storage(
        &mut self,
        storage: &WalStorage,
        through_op: u64,
    ) -> std::io::Result<()> {
        self.restore_retry_checkpoint_frontier_with_storage(storage, through_op)
            .await
            .map(|_| ())
    }

    /// Restore the checkpoint and return its recorded committed message frontier.
    ///
    /// # Errors
    /// As [`Self::restore_retry_checkpoint`].
    pub async fn restore_retry_checkpoint_frontier(
        &mut self,
        through_op: u64,
    ) -> std::io::Result<ReceiptFrontier> {
        self.restore_retry_checkpoint_frontier_with_storage(&self.storage(), through_op)
            .await
    }

    /// Read the committed frontier and receipts from the filesystem holding the WAL.
    ///
    /// # Errors
    /// Returns an error for missing, corrupt or incompatible retry protection.
    pub async fn restore_retry_checkpoint_frontier_with_storage(
        &mut self,
        storage: &impl DurableStorage,
        through_op: u64,
    ) -> std::io::Result<ReceiptFrontier> {
        // Only an install can leave a checkpoint at op zero.
        let opened = match self.retry_checkpoint_path(through_op) {
            Ok(path) => storage.open(&path, OpenMode::Read).await,
            Err(error) => Err(error),
        };
        let file = match opened {
            Ok(file) => file,
            Err(open_error)
                if through_op == 0 && open_error.kind() == std::io::ErrorKind::NotFound =>
            {
                self.restore_machines(None, through_op)
                    .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
                if let Ok(path) = self.retry_checkpoint_path(through_op)
                    && let Err(error) = reclaim_retry_checkpoint_files(storage, &path, true).await
                {
                    tracing::warn!(target: "partitions::state_transfer", %error, namespace_raw = self.consensus().group(), "cannot reclaim orphan receipt checkpoints during recovery");
                }
                return Ok(ReceiptFrontier::default());
            }
            Err(error) => return Err(error),
        };
        let bytes = read_retry_checkpoint(&file).await?;
        let wire = decode_retry_checkpoint(
            &bytes,
            self.consensus().group(),
            self.created_revision(),
            through_op,
        )?;
        let table = checked_retry_table(&wire, through_op, self.dedup().capacity())
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        self.restore_machines(wire.machines.as_ref(), through_op)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        self.follow_committed_peer_manifest();
        *self.dedup_mut() = table;
        let frontier = ReceiptFrontier::from_wire(
            &wire,
            self.state_machine::<PeerManifests>(PEER_MANIFEST_MACHINE),
        );
        self.restore_producers(wire.producers);
        self.history_transition = wire.history_transition;
        self.owner_retirement = wire.owner_retirement;
        self.consumer_group_polls.clear();
        self.consumer_group_owners = wire
            .owners
            .iter()
            .map(|installed| (installed.installation.group_id, *installed))
            .collect();
        self.required_metadata_frontier = self
            .required_metadata_frontier
            .max(wire.required_metadata_frontier);
        self.retirement_paid_through = self
            .retirement_paid_through
            .max(wire.retirement_paid_through);
        if let Err(error) =
            reclaim_retry_checkpoint_files(storage, &self.retry_checkpoint_path(through_op)?, true)
                .await
        {
            tracing::warn!(target: "partitions::state_transfer", %error, namespace_raw = self.consensus().group(), "cannot reclaim obsolete receipt checkpoints during recovery");
        }
        Ok(frontier)
    }

    // Call only after publication or validated recovery, under the partition owner.
    pub(crate) async fn reclaim_retry_checkpoints(&self, through_op: u64) -> std::io::Result<()> {
        reclaim_retry_checkpoint_files(
            &self.storage(),
            &self.retry_checkpoint_path(through_op)?,
            true,
        )
        .await
    }
}

async fn read_retry_checkpoint(file: &impl DurableFile) -> std::io::Result<Vec<u8>> {
    let invalid = |error: String| std::io::Error::new(std::io::ErrorKind::InvalidData, error);
    let length = file.length().await?;
    if length > RETRY_CHECKPOINT_BYTES_MAX as u64 {
        return Err(invalid(
            "receipt checkpoint exceeds the allocation limit".to_owned(),
        ));
    }
    let length = usize::try_from(length).map_err(|error| invalid(error.to_string()))?;
    file.read(0, length).await
}

/// Check a receipt checkpoint as a restart restores it, without changing it.
///
/// Reads the checkpoint through `through_op` in `wal_directory` through
/// `storage`, as [`IggyPartition::restore_retry_checkpoint`] does, and checks
/// its machine state against `machines`. Returns whether one was read.
///
/// # Errors
/// Returns an error for a missing, corrupt, foreign or unsupported checkpoint.
pub async fn inspect_retry_checkpoint<S: DurableStorage>(
    storage: &S,
    wal_directory: &Path,
    group: u64,
    created_revision: u64,
    through_op: u64,
    expected: Option<PartitionReleaseFloor>,
    machines: &mut StateMachines,
) -> std::io::Result<bool> {
    Ok(inspect_retry_checkpoint_frontier(
        storage,
        wal_directory,
        group,
        created_revision,
        through_op,
        expected,
        machines,
    )
    .await?
    .is_some())
}

/// Inspect the receipt checkpoint and return the committed message frontier it records.
/// An older local checkpoint can record zero even after messages were committed.
///
/// # Errors
/// As [`inspect_retry_checkpoint`].
pub async fn inspect_retry_checkpoint_frontier<S: DurableStorage>(
    storage: &S,
    wal_directory: &Path,
    group: u64,
    created_revision: u64,
    through_op: u64,
    expected: Option<PartitionReleaseFloor>,
    machines: &mut StateMachines,
) -> std::io::Result<Option<ReceiptFrontier>> {
    Ok(inspect_receipt_checkpoint(
        storage,
        wal_directory,
        group,
        created_revision,
        through_op,
        expected,
        machines,
    )
    .await?
    .map(|receipt| receipt.frontier))
}

/// Check a receipt checkpoint as [`inspect_retry_checkpoint`] does.
///
/// Returns the committed message frontier and the consumer group retirement
/// catalog that a restart restores from it, `None` without a checkpoint.
///
/// # Errors
/// The errors of [`inspect_retry_checkpoint`].
pub async fn inspect_receipt_checkpoint<S: DurableStorage>(
    storage: &S,
    wal_directory: &Path,
    group: u64,
    created_revision: u64,
    through_op: u64,
    expected: Option<PartitionReleaseFloor>,
    machines: &mut StateMachines,
) -> std::io::Result<Option<ReceiptCheckpoint>> {
    let invalid = |error: String| std::io::Error::new(std::io::ErrorKind::InvalidData, error);
    let path = wal_directory.join(format!(
        "{RETRY_CHECKPOINT_PREFIX}{through_op}{RETRY_CHECKPOINT_SUFFIX}"
    ));
    if through_op == 0
        && !matches!(expected, Some(PartitionReleaseFloor::Crossed(_)))
        && !storage.exists(&path).await?
    {
        return Ok(None);
    }
    let file = storage.open(&path, OpenMode::Read).await?;
    let bytes = read_retry_checkpoint(&file).await?;
    let wire = decode_retry_checkpoint(&bytes, group, created_revision, through_op)?;
    let _table = checked_retry_table(&wire, through_op, wire.dedup_capacity.max(1))
        .map_err(|error| invalid(error.to_string()))?;
    crate::release_activation::validate_release_snapshot(
        wire.machines.as_ref(),
        through_op,
        (group, created_revision),
        [
            expected.filter(|floor| {
                through_op != 0
                    || release_part(wire.machines.as_ref()).is_some()
                    || matches!(floor, PartitionReleaseFloor::Crossed(_))
            }),
            None,
        ],
    )
    .map_err(|error| invalid(error.to_string()))?;
    let peer = if let Some(snapshot) = &wire.machines {
        if snapshot.op() != through_op {
            return Err(invalid(format!(
                "receipt checkpoint carries machine state of op {} for op {through_op}",
                snapshot.op()
            )));
        }
        machines
            .restore(snapshot)
            .map_err(|error| invalid(error.to_string()))?;
        machines.machine::<PeerManifests>(PEER_MANIFEST_MACHINE)
    } else {
        None
    };
    Ok(Some(ReceiptCheckpoint {
        frontier: ReceiptFrontier::from_wire(&wire, peer),
        owner_retirement: wire.owner_retirement,
    }))
}

fn decode_retry_checkpoint(
    bytes: &[u8],
    group: u64,
    created_revision: u64,
    through_op: u64,
) -> std::io::Result<ConsumerOffsetsWire> {
    let content = split_verified_trailer(bytes).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "receipt checkpoint checksum mismatch",
        )
    })?;
    let mut cursor = LeCursor::new(content);
    let identity = (|| -> Result<bool, Truncated> {
        Ok(
            cursor.take(RETRY_CHECKPOINT_MAGIC.len())? == RETRY_CHECKPOINT_MAGIC
                && cursor.u64()? == group
                && cursor.u64()? == created_revision
                && cursor.u64()? == through_op,
        )
    })()
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "receipt checkpoint identity is truncated",
        )
    })?;
    if !identity {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "receipt checkpoint identity mismatch",
        ));
    }
    let wire = ConsumerOffsetsWire::decode(cursor.remaining())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    wire.validate_owners(created_revision, through_op)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    Ok(wire)
}
pub async fn write_retry_checkpoint(
    storage: &WalStorage,
    path: &Path,
    bytes: Vec<u8>,
) -> std::io::Result<()> {
    let temporary = path.with_extension(RETRY_CHECKPOINT_TEMP_SUFFIX.trim_start_matches('.'));
    write_scratch_file(storage, &temporary, bytes, DiskIo::Buffered).await?;
    storage.rename(&temporary, path).await?;
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "receipt checkpoint has no parent",
        )
    })?;
    storage.sync_directory(parent).await
}

/// Removes every receipt checkpoint next to `current`, and `current` too unless
/// `keep_current` is set.
pub async fn reclaim_retry_checkpoint_files(
    storage: &impl DurableStorage,
    current: &Path,
    keep_current: bool,
) -> std::io::Result<()> {
    let directory = current.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "receipt checkpoint has no parent",
        )
    })?;
    let entries = match storage.entries(directory).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        if entry.directory {
            continue;
        }
        let Some(name) = entry.name.to_str() else {
            continue;
        };
        let Some(number) = name.strip_prefix(RETRY_CHECKPOINT_PREFIX).and_then(|tail| {
            tail.strip_suffix(RETRY_CHECKPOINT_SUFFIX)
                .or_else(|| tail.strip_suffix(RETRY_CHECKPOINT_TEMP_SUFFIX))
        }) else {
            continue;
        };
        if number.parse::<u64>().is_err() {
            continue;
        }
        let path = directory.join(&entry.name);
        if keep_current && path == current {
            continue;
        }
        match storage.remove_file(&path).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                // Leave failed removals discoverable by the next checkpoint or recovery.
                tracing::warn!(target: "partitions::state_transfer", %error, path = %path.display(), "cannot remove obsolete receipt checkpoint");
            }
        }
    }
    storage.sync_directory(directory).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "simulator")]
    use crate::iggy_partition::tests::test_partition_with_replicas;
    use crate::release_activation::{
        DurableReleaseActivationBarrier, InitializedReleaseFloor, ReleaseActivationBarrier,
    };
    use journal::read_only_storage::ReadOnlyStorage;

    #[test]
    fn only_a_receipt_bound_to_the_same_prepare_can_prove_a_zero_frontier() {
        let mut wire = ConsumerOffsetsWire::default();
        assert_eq!(
            ReceiptFrontier::from_wire(&wire, None)
                .confirmed(Some(7))
                .unwrap(),
            None
        );
        wire.prepare_checksum = Some(7);
        let frontier = ReceiptFrontier::from_wire(&wire, None);
        assert_eq!(frontier.confirmed(Some(7)).unwrap(), Some(0));
        assert_eq!(
            frontier.confirmed(Some(8)).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        assert!(frontier.confirmed(None).is_err());
    }

    #[compio::test]
    async fn given_a_linked_receipt_temp_file_when_publishing_should_preserve_the_old_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let previous = directory.path().join("receipts-1.checkpoint");
        let temporary = directory.path().join("receipts-2.checkpoint.tmp");
        let current = directory.path().join("receipts-2.checkpoint");
        std::fs::write(&previous, b"previous").unwrap();
        std::fs::hard_link(&previous, &temporary).unwrap();

        write_retry_checkpoint(&WalStorage::default(), &current, b"current".to_vec())
            .await
            .unwrap();

        assert_eq!(std::fs::read(previous).unwrap(), b"previous");
        assert_eq!(std::fs::read(current).unwrap(), b"current");
        assert!(!temporary.exists());
    }

    #[cfg(feature = "simulator")]
    #[test]
    fn given_op_zero_when_checking_simulated_receipts_should_validate_any_installed_checkpoint() {
        let mut partition = test_partition_with_replicas(1);
        partition.set_partition_dir("partition".into());
        partition.check_simulated_receipts(|_| None).unwrap();

        let mut bytes = partition.encode_retry_checkpoint(0).unwrap();
        partition
            .check_simulated_receipts(|_| Some(bytes.clone()))
            .unwrap();
        bytes[0] ^= 1;
        let error = partition
            .check_simulated_receipts(|_| Some(bytes))
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[compio::test]
    async fn given_an_activated_partition_when_a_checkpoint_predates_the_floor_should_refuse_it() {
        let directory = tempfile::tempdir().unwrap();
        let storage = ReadOnlyStorage::new(directory.path()).unwrap();
        let mut machines = StateMachines::default();
        let inherited = PartitionReleaseFloor::Initialized(InitializedReleaseFloor {
            generation: 1,
            published_op: 2,
            namespace: 2,
            incarnation: 3,
            level: 2,
        });
        let crossed = PartitionReleaseFloor::Crossed(DurableReleaseActivationBarrier {
            barrier: ReleaseActivationBarrier {
                generation: 1,
                authorized_op: 2,
                namespace: 2,
                incarnation: 3,
                configuration_epoch: 0,
                source_level: 1,
                target_level: 2,
                inventory_digest: [1; 32],
            },
            op: 1,
            checksum: 42,
        });
        assert!(
            !inspect_retry_checkpoint(
                &storage,
                directory.path(),
                2,
                3,
                0,
                Some(inherited),
                &mut machines
            )
            .await
            .unwrap()
        );
        assert_eq!(
            inspect_retry_checkpoint(
                &storage,
                directory.path(),
                2,
                3,
                0,
                Some(crossed),
                &mut machines
            )
            .await
            .unwrap_err()
            .kind(),
            std::io::ErrorKind::NotFound
        );
        let path = directory.path().join(format!(
            "{RETRY_CHECKPOINT_PREFIX}1{RETRY_CHECKPOINT_SUFFIX}"
        ));
        let wire = ConsumerOffsetsWire {
            dedup_capacity: 1,
            ..Default::default()
        };
        let bytes = retry_checkpoint_bytes(2, 3, 1, &wire);
        std::fs::write(&path, &bytes).unwrap();
        for floor in [inherited, crossed] {
            let error = inspect_retry_checkpoint(
                &storage,
                directory.path(),
                2,
                3,
                1,
                Some(floor),
                &mut machines,
            )
            .await
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("release activation floor is missing"),
                "{error}"
            );
        }
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }

    #[compio::test]
    async fn given_a_checkpoint_without_capacity_when_inspected_should_refuse_nonzero_history() {
        let directory = tempfile::tempdir().unwrap();
        let storage = ReadOnlyStorage::new(directory.path()).unwrap();
        let path = directory.path().join(format!(
            "{RETRY_CHECKPOINT_PREFIX}1{RETRY_CHECKPOINT_SUFFIX}"
        ));
        let mut machines = StateMachines::default();
        for capacity in [0, 1] {
            let wire = ConsumerOffsetsWire {
                dedup_capacity: capacity,
                ..Default::default()
            };
            std::fs::write(&path, retry_checkpoint_bytes(2, 3, 1, &wire)).unwrap();
            let result =
                inspect_retry_checkpoint(&storage, directory.path(), 2, 3, 1, None, &mut machines)
                    .await;
            if capacity == 0 {
                assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidData);
            } else {
                assert!(result.unwrap());
            }
        }
    }
}
