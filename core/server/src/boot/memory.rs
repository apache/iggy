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
use std::sync::atomic::AtomicUsize;

use configs::partition::SEGMENT_SIZE_OVERSHOOT_BYTES;
use configs::server::ServerConfig;
use iggy_common::{DEFAULT_SEGMENT_SIZE, IggyByteSize};
use partitions::RepairMemoryBudget;
use shard::PARTITION_TRANSFERS_INFLIGHT_MAX;
use tracing::{error, info, warn};

use crate::server_error::ServerError;

#[derive(Clone)]
pub(super) struct PartitionMemory {
    pub repair: Arc<RepairMemoryBudget>,
    pub transfer_slots: Arc<AtomicUsize>,
}

impl PartitionMemory {
    pub fn resolve(config: &mut ServerConfig, owners: u16) -> Result<Self, ServerError> {
        let host_bytes = crate::sysinfo_probe::probe_system_stats().total_memory;
        let slots = size_partition_memory(config, host_bytes, owners)?;
        let repair_bytes = usize::try_from(config.partition.repair_memory_bytes_max.as_bytes_u64())
            .map_err(|_| {
                ServerError::Config(configs::ConfigurationError::InvalidConfigurationValue)
            })?;
        Ok(Self {
            repair: Arc::new(RepairMemoryBudget::new(repair_bytes)),
            transfer_slots: Arc::new(AtomicUsize::new(slots)),
        })
    }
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
    if segment > partition_bytes || segment == 0 {
        error!(
            host_bytes,
            artifact_bytes = segment,
            available_bytes = partition_bytes,
            "partition.transfer_artifact_bytes_max cannot fit one legal transfer with memory reserved for the node"
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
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
    fn given_a_legal_segment_larger_than_host_memory_when_sizing_a_cluster_should_refuse_boot() {
        let mut config = ServerConfig::default();
        config.cluster.enabled = true;
        assert!(size_partition_memory(&mut config, 1 << 30, 2).is_err());
    }
}
