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

use std::sync::Arc;

use configs::partition::SEGMENT_SIZE_OVERSHOOT_BYTES;
use configs::server::ServerConfig;
use configs::tiered_storage::{TieredStorageBackend, TieredStorageConfig};
use iggy_common::{DEFAULT_SEGMENT_SIZE, IggyByteSize};
use journal::partition_journal::APPEND_EXTENT_BYTES_MAX;
use partitions::{
    APPEND_BATCH_WAL_BYTES_MAX, FRESH_CACHE_BYTES, ReadCache, RepairMemoryBudget, TransferSlots,
};
use server_common::disk_io::{BLOCK_SIZE, DiskIo};
use server_common::poll::IMMEDIATE_REPLY_BYTES;
use shard::PARTITION_TRANSFERS_INFLIGHT_MAX;
use shard::shards_table::PartitionShards;
use tracing::{error, info, warn};

use crate::server_error::ServerError;

#[derive(Clone)]
pub(super) struct PartitionMemory {
    pub repair: Arc<RepairMemoryBudget>,
    pub transfer_slots: TransferSlots,
}

impl PartitionMemory {
    pub fn resolve(
        config: &mut ServerConfig,
        shards: PartitionShards,
    ) -> Result<Self, ServerError> {
        let host_bytes = crate::sysinfo_probe::probe_system_stats().total_memory;
        let slots = size_partition_memory(config, host_bytes, shards.owner_count())?;
        log_direct_io_budgets(config, shards.shard_count(), host_bytes);
        let repair_bytes = usize::try_from(config.partition.repair_memory_bytes_max.as_bytes_u64())
            .map_err(|_| {
                ServerError::Config(configs::ConfigurationError::InvalidConfigurationValue)
            })?;
        Ok(Self {
            repair: Arc::new(RepairMemoryBudget::new(repair_bytes)),
            transfer_slots: TransferSlots::new(slots),
        })
    }
}

fn log_direct_io_budgets(config: &ServerConfig, shards: u16, host_bytes: u64) {
    if config.partition.disk_io != DiskIo::Direct {
        return;
    }
    let tier = &config.tiered_storage;
    let backend = tier.backend != TieredStorageBackend::None;
    let services = u64::from(backend) + config.geo.store_peers().count() as u64;
    let cache = tier.read_cache_size.as_bytes_u64();
    let block = tier.read_cache_block_size.as_bytes_u64();
    let idle_read_buffers = ReadCache::idle_blocks(block, cache) * block;
    if cache == 0 {
        warn!(
            "direct reads bypass the cache and readahead because tiered_storage.read_cache_size is zero"
        );
    } else if tier.read_cache_size == TieredStorageConfig::default().read_cache_size {
        warn!(
            read_cache_size = cache,
            "direct I/O uses the default per-shard read cache in place of the kernel page cache"
        );
    }
    let cache = if cache == 0 && backend {
        FRESH_CACHE_BYTES as u64
    } else {
        cache
    };
    let demand = tier.jobs.demand_fetch_bytes.as_bytes_u64();
    let speculative = tier.jobs.speculative_fetch_bytes.as_bytes_u64();
    let remote = services.saturating_mul(demand.saturating_add(speculative));
    let fresh = if backend {
        tier.fresh_pending_bytes.as_bytes_u64()
    } else {
        0
    };
    let transfer = config
        .partition
        .transfer_served_cache_bytes_max
        .as_bytes_u64();
    let deferred = config
        .sharding
        .deferred_poll_max_inflight_bytes
        .as_bytes_u64();
    let immediate = IMMEDIATE_REPLY_BYTES as u64;
    let journal = config
        .partition
        .journal_memory_node_bytes_max
        .as_bytes_u64();
    let held_read_blocks = demand;
    let per_shard = [
        cache,
        idle_read_buffers,
        demand,
        speculative,
        held_read_blocks,
        remote,
        fresh,
        transfer,
        deferred,
        immediate,
        APPEND_EXTENT_BYTES_MAX,
    ]
    .into_iter()
    .fold(0_u64, u64::saturating_add);
    let node = journal.saturating_add(per_shard.saturating_mul(u64::from(shards)));
    if node > host_bytes {
        warn!(
            host_bytes,
            node_budget_bytes = node,
            shards,
            "direct I/O budgets exceed host memory capacity"
        );
    }
    info!(
        shards,
        services,
        node_budget_bytes = node,
        node_journal_bytes = journal,
        per_shard_bytes = per_shard,
        cache,
        idle_read_buffers,
        demand,
        speculative,
        held_read_blocks,
        remote,
        fresh,
        transfer,
        deferred,
        immediate,
        append_extents = APPEND_EXTENT_BYTES_MAX,
        carry_per_tail = BLOCK_SIZE,
        wal_per_active_group = APPEND_BATCH_WAL_BYTES_MAX,
        "direct I/O budgets in bytes, excluding per-partition buffers, oversized operations and bulk jobs"
    );
}

pub(in crate::boot) fn partition_io_limits(
    sharding: &configs::sharding::ShardingConfig,
) -> Result<shard::PartitionIoLimits, shard::PartitionIoLimitsError> {
    shard::PartitionIoLimits::new(
        sharding.partition_io_capacity,
        sharding
            .partition_io_bytes_max
            .map(|bytes| usize::try_from(bytes.as_bytes_u64()))
            .transpose()
            .map_err(|_| shard::PartitionIoLimitsError::Overflow)?,
    )
}

fn size_partition_memory(
    config: &mut ServerConfig,
    host_bytes: u64,
    owners: u16,
) -> Result<usize, ServerError> {
    if host_bytes == 0 {
        error!("cannot determine host or cgroup memory capacity for partition budgets");
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    let io = partition_io_limits(&config.sharding)?;
    let owner_count = u64::from(owners);
    if (io.bytes_max() as u64).saturating_mul(owner_count) > host_bytes {
        warn!(
            host_bytes,
            owning_shards = owners,
            per_shard_bytes = io.bytes_max(),
            "sharding.partition_io_bytes_max across owning shards exceeds host memory capacity"
        );
    }
    let process_headroom = host_bytes / 4;
    let partition_bytes = host_bytes - process_headroom;
    let (slots, reserved) = receive_capacity(config, host_bytes, partition_bytes, owners)?;
    let available = partition_bytes - reserved;
    let partition = &mut config.partition;
    if available / 4 < owner_count {
        error!(
            host_bytes,
            owning_shards = owners,
            "insufficient memory for each partition shard"
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    let journal = available / 2;
    limit(
        "partition.journal_memory_node_bytes_max",
        &mut partition.journal_memory_node_bytes_max,
        journal,
        host_bytes,
        1,
    );
    limit(
        "partition.wal_reload_node_bytes_max",
        &mut partition.wal_reload_node_bytes_max,
        journal,
        host_bytes,
        1,
    );
    limit(
        "partition.repair_memory_bytes_max",
        &mut partition.repair_memory_bytes_max,
        available / 4,
        host_bytes,
        1,
    );
    limit(
        "partition.transfer_served_cache_bytes_max",
        &mut partition.transfer_served_cache_bytes_max,
        available / 4 / owner_count,
        host_bytes,
        owner_count,
    );
    let resident_bytes = partition
        .transfer_artifact_bytes_max
        .as_bytes_u64()
        .max(DEFAULT_SEGMENT_SIZE.saturating_add(SEGMENT_SIZE_OVERSHOOT_BYTES));
    let partition_transfer_admission_cap =
        (partition.transfer_served_cache_bytes_max.as_bytes_u64() / resident_bytes).max(1);
    if partition_transfer_admission_cap < 2 {
        warn!(
            partition_transfer_admission_cap,
            transfer_served_cache_bytes_max =
                partition.transfer_served_cache_bytes_max.as_bytes_u64(),
            resident_bytes,
            "partition memory limits allow only one concurrent served transfer per owning shard"
        );
    }
    info!(
        host_bytes,
        owning_shards = owners,
        transfer_slots = slots,
        partition_transfer_admission_cap,
        "resolved partition memory limits"
    );
    Ok(slots)
}

fn receive_capacity(
    config: &ServerConfig,
    host_bytes: u64,
    partition_bytes: u64,
    owners: u16,
) -> Result<(usize, u64), ServerError> {
    let shard_slots = usize::from(owners) * PARTITION_TRANSFERS_INFLIGHT_MAX;
    let segment = config.partition.transfer_artifact_bytes_max.as_bytes_u64();
    if !config.cluster.enabled {
        if segment > host_bytes {
            warn!(
                host_bytes,
                artifact_bytes = segment,
                "partition.transfer_artifact_bytes_max exceeds host memory capacity"
            );
        }
        return Ok((shard_slots, 0));
    }
    if segment == 0 {
        error!(
            artifact_bytes = segment,
            "partition.transfer_artifact_bytes_max must be greater than zero"
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    if partition_bytes.saturating_sub(segment) / 4 < u64::from(owners) {
        let reserved = host_bytes / 2;
        warn!(
            host_bytes,
            artifact_bytes = segment,
            reserved_bytes = reserved,
            effective_slots = 1,
            "cannot reserve memory for a maximum-size partition transfer. Continuing with one receive slot. Large transfers can exhaust memory"
        );
        return Ok((1, reserved));
    }
    let count = usize::try_from(host_bytes / 2 / segment)
        .unwrap_or(usize::MAX)
        .clamp(1, shard_slots);
    if count < shard_slots {
        warn!(
            host_bytes,
            artifact_bytes = segment,
            configured_slots = shard_slots,
            effective_slots = count,
            "limiting concurrent partition receives across all owning shards to fit node memory"
        );
    }
    Ok((count, count as u64 * segment))
}

fn limit(setting: &str, value: &mut IggyByteSize, maximum: u64, host_bytes: u64, shards: u64) {
    let configured_bytes = value.as_bytes_u64();
    if configured_bytes > maximum {
        warn!(
            setting,
            configured_bytes,
            effective_bytes = maximum,
            host_bytes,
            shards,
            "lowering partition memory ceiling to fit host memory capacity"
        );
        *value = IggyByteSize::from(maximum);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_two_partition_shards_on_a_small_host_when_sizing_defaults_should_leave_room_for_the_node()
     {
        const HOST_BYTES: u64 = 2 << 30;
        const OWNERS: u16 = 2;
        let mut config = ServerConfig::default();
        config.cluster.enabled = true;
        assert_eq!(
            size_partition_memory(&mut config, HOST_BYTES, OWNERS).unwrap(),
            1
        );
        let partition = &config.partition;
        let journal = partition.journal_memory_node_bytes_max.as_bytes_u64();
        let cache = partition.transfer_served_cache_bytes_max.as_bytes_u64() * u64::from(OWNERS);
        let repair = partition.repair_memory_bytes_max.as_bytes_u64();
        let segment = partition.transfer_artifact_bytes_max.as_bytes_u64();
        assert_eq!(journal, 224 << 20);
        assert!(journal + cache + repair + segment < HOST_BYTES);
        assert!(partition.wal_reload_node_bytes_max.as_bytes_u64() <= journal);
        assert_eq!(segment, 1088 << 20);
    }

    #[test]
    fn given_unknown_memory_capacity_when_sizing_defaults_should_refuse_boot() {
        assert!(size_partition_memory(&mut ServerConfig::default(), 0, 1).is_err());
    }

    #[test]
    fn given_smaller_explicit_budgets_when_sizing_should_keep_the_configured_values() {
        let mut config = ServerConfig::default();
        config.cluster.enabled = true;
        config.partition.journal_memory_node_bytes_max = IggyByteSize::from(1_u64 << 20);
        config.partition.wal_reload_node_bytes_max = IggyByteSize::from(1_u64 << 19);
        config.partition.transfer_served_cache_bytes_max = IggyByteSize::from(1_u64 << 18);
        config.partition.repair_memory_bytes_max = IggyByteSize::from(1_u64 << 17);
        let before = config.partition.clone();
        let slots = size_partition_memory(&mut config, 2 << 30, 2).unwrap();
        assert_eq!(slots, 1);
        assert_eq!(
            config.partition.journal_memory_node_bytes_max,
            before.journal_memory_node_bytes_max
        );
        assert_eq!(
            config.partition.wal_reload_node_bytes_max,
            before.wal_reload_node_bytes_max
        );
        assert_eq!(
            config.partition.transfer_served_cache_bytes_max,
            before.transfer_served_cache_bytes_max
        );
        assert_eq!(
            config.partition.repair_memory_bytes_max,
            before.repair_memory_bytes_max
        );
    }

    #[test]
    fn given_a_small_cluster_host_when_sizing_should_allow_boot_with_reduced_budgets() {
        for host_bytes in [128 << 20, 256 << 20, 512 << 20, 1 << 30, 1450 << 20] {
            let mut config = ServerConfig::default();
            config.cluster.enabled = true;
            assert_eq!(
                size_partition_memory(&mut config, host_bytes, 2).unwrap(),
                1
            );
            let partition = &config.partition;
            assert_eq!(
                partition.journal_memory_node_bytes_max.as_bytes_u64(),
                host_bytes / 8
            );
            assert_eq!(
                partition.wal_reload_node_bytes_max.as_bytes_u64(),
                host_bytes / 8
            );
            assert_eq!(
                partition.repair_memory_bytes_max.as_bytes_u64(),
                host_bytes / 16
            );
            assert_eq!(
                partition.transfer_served_cache_bytes_max.as_bytes_u64(),
                host_bytes / 32
            );
            assert_eq!(
                partition.transfer_artifact_bytes_max.as_bytes_u64(),
                1088 << 20
            );
        }
    }

    #[test]
    fn given_memory_near_one_artifact_when_sizing_a_cluster_should_keep_nonzero_budgets() {
        let artifact_bytes = ServerConfig::default()
            .partition
            .transfer_artifact_bytes_max
            .as_bytes_u64();
        let threshold = artifact_bytes * 4 / 3;
        for host_bytes in threshold - 16..=threshold + 16 {
            let mut config = ServerConfig::default();
            config.cluster.enabled = true;
            assert_eq!(
                size_partition_memory(&mut config, host_bytes, 2).unwrap(),
                1
            );
            let partition = &config.partition;
            assert!(partition.journal_memory_shard_bytes_max(2) > 0);
            assert!(partition.wal_reload_shard_bytes_max(2) > 0);
            assert!(partition.repair_memory_bytes_max.as_bytes_u64() > 0);
            assert!(partition.transfer_served_cache_bytes_max.as_bytes_u64() > 0);
        }
    }

    #[test]
    fn given_a_zero_artifact_ceiling_when_sizing_a_cluster_should_refuse_boot() {
        let mut config = ServerConfig::default();
        config.cluster.enabled = true;
        config.partition.transfer_artifact_bytes_max = IggyByteSize::from(0_u64);
        assert!(size_partition_memory(&mut config, 1 << 30, 2).is_err());
    }
}
