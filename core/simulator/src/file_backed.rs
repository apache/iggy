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

use std::num::NonZeroU64;
use std::rc::Rc;
use std::sync::Arc;

use configs::ConfigurationError;
use configs::partition::PartitionConfig;
use configs::server::ServerConfig;
use configs::tiered_storage::TieredStorageConfig;
use iggy_common::{
    DEFAULT_MESSAGES_REQUIRED_TO_SAVE, DEFAULT_PREALLOCATE_SEGMENTS, DEFAULT_SEGMENT_SIZE,
    DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE, IggyByteSize, Validatable,
};
use partitions::{
    CheckpointDelays, DiskSample, FreeSpaceReserve, IggyPartitions, PartitionPathLayout,
    PartitionsConfig, RepairMemoryBudget, RepairRingBudget, TransferSlots,
};
use server_common::DiskUsage;
use server_common::disk_io::DiskIo;
use server_common::sharding::ShardId;
use shard::shards_table::PartitionShards;
use shard::{PARTITION_TRANSFERS_INFLIGHT_MAX, REPAIR_CHUNK_MAX};

use crate::bus::SharedSimOutbox;
use crate::deps::SimSuperblock;
use crate::{Simulator, replica};

// The process-wide usage counter includes other simulations and host I/O.
// Only pending bytes and transfer leases change a simulator's fixed sample.
static EMPTY_DISK_USAGE: DiskUsage = DiskUsage::new();

/// Limits for a file-backed simulation. Node budgets come from the server
/// defaults without host-dependent memory or disk probes.
#[derive(Clone, Debug)]
pub struct FileBackedConfig {
    /// WAL, ring caps, repair memory and checkpoint policy for each replica.
    pub partition: PartitionConfig,
    /// Rotation threshold for topics without their own segment size.
    pub segment_size: IggyByteSize,
    /// Flush a partition at this many pending messages or at the byte threshold.
    pub messages_required_to_save: u32,
    /// Flush a partition at this many pending bytes.
    pub size_of_messages_required_to_save: IggyByteSize,
    /// Maximum prepares served per repair round.
    pub repair_chunk_max: NonZeroU64,
    /// Shared receive permits. `None` budgets [`PARTITION_TRANSFERS_INFLIGHT_MAX`]
    /// permits per partition owner. The replica's free-space reserve also caps
    /// concurrent receives across all owners at [`PARTITION_TRANSFERS_INFLIGHT_MAX`].
    pub transfer_slots: Option<usize>,
    /// Free bytes above the server reserve, shared by a replica's shards.
    pub transfer_space: IggyByteSize,
}

impl Default for FileBackedConfig {
    fn default() -> Self {
        Self {
            partition: PartitionConfig::default(),
            segment_size: IggyByteSize::new(DEFAULT_SEGMENT_SIZE),
            messages_required_to_save: DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
            size_of_messages_required_to_save: IggyByteSize::new(
                DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            ),
            repair_chunk_max: const { NonZeroU64::new(REPAIR_CHUNK_MAX).expect("positive repair chunk") },
            transfer_slots: None,
            transfer_space: IggyByteSize::new(u64::MAX),
        }
    }
}

pub struct ReplicaLimits<'a> {
    pub config: &'a FileBackedConfig,
    shards: PartitionShards,
    repair: Arc<RepairMemoryBudget>,
    slots: TransferSlots,
    space: Arc<FreeSpaceReserve>,
}

impl FileBackedConfig {
    /// # Errors
    /// Returns a configuration error if there are no shards, partition limits
    /// are invalid or a partition owner receives no share of a node budget.
    pub fn validate_partition(&self, shard_count: u16) -> Result<(), ConfigurationError> {
        if shard_count == 0 {
            eprintln!("simulator: shard count must be positive");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        self.partition.validate()?;
        let owners = Self::partition_shards(shard_count, &ServerConfig::default()).owner_count();
        server::boot::check_partition_budgets(&self.partition, owners)
    }

    const fn partition_shards(shard_count: u16, defaults: &ServerConfig) -> PartitionShards {
        PartitionShards::new(
            shard_count,
            defaults.cluster.coordinator.skip_shard_zero_for_partitions,
        )
    }

    pub(super) fn for_replica(&self, shard_count: u16) -> ReplicaLimits<'_> {
        let defaults = ServerConfig::default();
        let shards = Self::partition_shards(shard_count, &defaults);
        let slots = self.transfer_slots.unwrap_or_else(|| {
            usize::from(shards.owner_count()) * PARTITION_TRANSFERS_INFLIGHT_MAX
        });
        let repair = usize::try_from(self.partition.repair_memory_bytes_max.as_bytes_u64())
            .unwrap_or(usize::MAX);

        let reserve = defaults.node.free_space_reserve.as_bytes_u64();
        let space = FreeSpaceReserve::new(reserve, &EMPTY_DISK_USAGE);
        space.observe(
            DiskSample {
                total: u64::MAX,
                free: reserve.saturating_add(self.transfer_space.as_bytes_u64()),
            },
            0,
        );
        ReplicaLimits {
            config: self,
            shards,
            repair: Arc::new(RepairMemoryBudget::new(repair)),
            slots: TransferSlots::new(slots),
            space: Arc::new(space),
        }
    }

    pub(super) fn partitions_config(&self) -> PartitionsConfig {
        PartitionsConfig {
            messages_required_to_save: self.messages_required_to_save,
            size_of_messages_required_to_save: self.size_of_messages_required_to_save,
            disk_io: self.partition.disk_io,
            validate_checksum: self.partition.validate_checksum,
            segment_size: self.segment_size,
            preallocate_segments: DEFAULT_PREALLOCATE_SEGMENTS,
            key_context: replica::key_context(),
            path_layout: PartitionPathLayout {
                streams_root: "/streams".to_owned(),
            },
        }
    }
}

impl Simulator {
    /// A reservation that cannot fit even after all concurrent writes finish.
    #[must_use]
    pub fn oversized_transfer(&self) -> Option<u64> {
        let bytes = self.transfer_history.refused_staging_bytes();
        (bytes > self.file_backed.transfer_space.as_bytes_u64()).then_some(bytes)
    }
}

impl ReplicaLimits<'_> {
    pub(super) fn configure_shard(&self, shard: &replica::Replica) {
        let settings = &self.config.partition;
        shard.set_served_segment_cache_bytes_max(
            settings.transfer_served_cache_bytes_max.as_bytes_u64(),
        );
        shard.set_partition_artifact_len_max(settings.transfer_artifact_bytes_max.as_bytes_u64());
        shard.set_repair_chunk_max(self.config.repair_chunk_max.get());
    }

    pub(super) fn partitions(
        &self,
        shard_idx: u16,
        total: usize,
        tiered: &TieredStorageConfig,
    ) -> IggyPartitions<SharedSimOutbox, SimSuperblock> {
        let settings = &self.config.partition;
        let owners = self.shards.owner_count();
        let owns_partitions = shard_idx >= self.shards.first_owner();
        let capacity = if owns_partitions {
            total.div_ceil(usize::from(owners)).saturating_mul(2)
        } else {
            0
        };
        let mut partitions = IggyPartitions::with_capacity(
            ShardId::new(shard_idx),
            self.config.partitions_config(),
            capacity,
        )
        .with_transfer_space(Some(Arc::clone(&self.space)))
        .with_repair_memory(Arc::clone(&self.repair))
        .with_transfer_slots(self.slots.clone())
        .with_checkpoint_delays(CheckpointDelays::new(
            settings.checkpoint_idle_delay.get_duration(),
            settings.checkpoint_max_delay.get_duration(),
        ));
        if owns_partitions {
            let bytes = usize::try_from(settings.journal_memory_shard_bytes_max(owners))
                .unwrap_or(usize::MAX);
            partitions = partitions
                .with_repair_rings(Rc::new(RepairRingBudget::new(bytes)))
                .with_wal_reload_budget(settings.wal_reload_shard_bytes_max(owners));
        }
        if settings.disk_io == DiskIo::Direct {
            partitions.set_read_cache(server::read_cache(tiered));
        }
        partitions
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_zero_shards_when_validating_partitions_should_reject_the_configuration() {
        let config = FileBackedConfig::default();
        assert_eq!(
            config.validate_partition(0),
            Err(ConfigurationError::InvalidConfigurationValue)
        );
        assert_eq!(config.validate_partition(1), Ok(()));
    }

    #[test]
    fn given_one_receive_slot_when_a_shard_claims_it_should_block_only_its_replica() {
        const SHARDS: u16 = 2;
        const SPACE: u64 = 4096;
        let config = FileBackedConfig {
            partition: PartitionConfig {
                disk_io: DiskIo::Direct,
                ..PartitionConfig::default()
            },
            transfer_slots: Some(1),
            transfer_space: IggyByteSize::new(SPACE),
            ..FileBackedConfig::default()
        };
        let tiered = TieredStorageConfig::default();
        let first = config.for_replica(SHARDS);
        let owner = first.partitions(0, 0, &tiered);
        let peer = first.partitions(1, 0, &tiered);
        let other = config.for_replica(SHARDS).partitions(0, 0, &tiered);

        assert!(peer.read_cache().is_some());
        assert!(peer.checkpoint_delays().is_some());
        assert_eq!(
            peer.wal_reload_bytes_max(),
            Some(config.partition.wal_reload_node_bytes_max.as_bytes_u64() / u64::from(SHARDS))
        );
        let slot = owner
            .try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
            .unwrap();
        assert!(
            peer.try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
                .is_none()
        );
        assert!(
            other
                .try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
                .is_some()
        );
        let space = peer.transfer_space().unwrap();
        assert_eq!(space.free_bytes() - space.reserve_bytes(), SPACE);
        owner.transfer_space().unwrap().add_pending(SPACE);
        assert_eq!(space.free_bytes(), space.reserve_bytes());
        owner.transfer_space().unwrap().release_pending(SPACE);
        drop(slot);
        assert!(
            peer.try_transfer_slot(PARTITION_TRANSFERS_INFLIGHT_MAX)
                .is_some()
        );
    }
}
