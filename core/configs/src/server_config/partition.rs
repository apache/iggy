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

//! On-disk schema for the per-partition consensus plane.
//!
//! Capacity knobs previously hardcoded in the runtime crates:
//!
//! - `prepare_queue_depth` -> `consensus::PIPELINE_PREPARE_QUEUE_MAX`
//!   (the pipeline's in-flight prepare bound; submits beyond it bounce
//!   with the transient prepare-queue-full path the SDK retries)
//! - `evicted_ring_capacity` -> `partitions::EVICTED_RING_CAPACITY` and
//!   `evicted_ring_bytes_max` -> `partitions::EVICTED_RING_BYTES_MAX`
//!   (the per-partition journal-repair retention ring's dual ceilings)
//!
//! Distinct from `[metadata]` (a single, shard-0-global VSR plane) because
//! partition pipelines exist PER PARTITION: the request queue (`depth * 2` slots)
//! pins full inbound produce batches, so pinned memory scales with the partition
//! count. The default mirrors the runtime constant; the ceiling matches metadata's,
//! since both planes ship the same `DoViewChange` suffix over the same bitsets (see
//! [`MAX_PARTITION_PREPARE_QUEUE_DEPTH`]).
//!
//! The default is a duplicated literal rather than an import so
//! `core/configs` does not grow a build-time edge onto `core/consensus`
//! (mirroring [`super::metadata`]). `core/server`'s bootstrap pins the
//! literal against the runtime constant with a static assert.

use super::COMPONENT;
use crate::ConfigurationError;
use crate::common::validators::SEGMENT_MAX_SIZE_BYTES;
use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::{IggyByteSize, IggyDuration, Validatable};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use server_common::disk_io::DiskIo;
use std::num::NonZeroU32;
use std::time::Duration;

/// Mirrors `consensus::PIPELINE_PREPARE_QUEUE_MAX`.
pub const DEFAULT_PARTITION_PREPARE_QUEUE_DEPTH: usize = 32;

/// Upper bound on `prepare_queue_depth`.
///
/// Pinned by the view-change wire format, and equal to
/// [`super::metadata::MAX_METADATA_PREPARE_QUEUE_DEPTH`] for that reason: a
/// `DoViewChange` carries the sender's uncommitted suffix spanning `commit..=op`
/// with one nack bit and one present bit per entry, each bitset a single `u128`
/// (`consensus::DVC_HEADERS_MAX` = 128). This depth bounds `op - commit`, so a
/// deeper queue produces entries the new primary can neither adopt nor prove dead.
/// The reserved head slot leaves room for the head op.
///
/// The memory bound (`depth * 2 * partition_count * batch_size` of pinned produce
/// batches) still holds and is looser, so the wire is what decides.
pub const MAX_PARTITION_PREPARE_QUEUE_DEPTH: usize = 127;

/// Most one segment can overshoot its size cap.
///
/// Rotation checks the cap AFTER appending, so a sealed segment runs up to one
/// maximum batch past the per-topic `segment_size`, whose own ceiling is the
/// compile-time [`SEGMENT_MAX_SIZE_BYTES`].
///
/// Tracks the shipped `message_bus.max_message_size`, which is what actually
/// bounds an appendable batch.
///
/// Mirrors `shard::SEGMENT_SIZE_OVERSHOOT_BYTES`, which the serving side uses as
/// the floor of its admission divisor.
pub const SEGMENT_SIZE_OVERSHOOT_BYTES: u64 = 64 * 1024 * 1024;

/// Distinct max-size segments the served-payload budget is sized to hold at
/// once, and so the concurrent state transfers a shard admits.
///
/// Mirrors `shard::CONCURRENT_SERVED_SEGMENTS`.
pub const CONCURRENT_SERVED_SEGMENTS: u64 = 2;

/// Mirrors the free const `shard::PARTITION_ARTIFACT_LEN_DEFAULT` (segment
/// ceiling plus the one whole batch a segment may close past it).
pub const DEFAULT_TRANSFER_ARTIFACT_BYTES_MAX: u64 =
    SEGMENT_MAX_SIZE_BYTES + SEGMENT_SIZE_OVERSHOOT_BYTES;

/// Room for [`CONCURRENT_SERVED_SEGMENTS`] served segments at the size a
/// SEALED one actually reaches.
///
/// That size is the artifact ceiling above, not the configured segment
/// target. Sized off the target instead, two admitted pulls would not both
/// fit and would evict each other on every chunk. Mirrors the free const
/// `shard::SERVED_SEGMENT_CACHE_BYTES_DEFAULT`.
pub const DEFAULT_TRANSFER_SERVED_CACHE_BYTES_MAX: u64 =
    CONCURRENT_SERVED_SEGMENTS * DEFAULT_TRANSFER_ARTIFACT_BYTES_MAX;

/// Upper bound on the two state-transfer byte knobs. A typo guard, not a sizing
/// endorsement: both are PER SHARD, so a slipped digit multiplies by the core
/// count.
pub const MAX_TRANSFER_BYTES: u64 = 64 * 1024 * 1024 * 1024;

/// Upper bound on `offset_reservation_lease`: a typo guard, so a slipped digit
/// cannot reach the arithmetic in the append fence.
pub const MAX_OFFSET_RESERVATION_LEASE: u32 = 16 * 1024 * 1024;

/// Mirrors `partitions::DEFAULT_OFFSET_RESERVATION_LEASE`; pinned against drift
/// by `default_offset_reservation_lease_matches_partitions_constant` in the
/// server crate, which can see both.
pub const DEFAULT_OFFSET_RESERVATION_LEASE: u32 = 64 * 1024;

/// Serde fallback for a `[partition]` table that omits
/// `offset_reservation_lease`.
#[expect(
    clippy::expect_used,
    reason = "DEFAULT_OFFSET_RESERVATION_LEASE is a nonzero literal"
)]
const fn default_offset_reservation_lease() -> NonZeroU32 {
    NonZeroU32::new(DEFAULT_OFFSET_RESERVATION_LEASE)
        .expect("DEFAULT_OFFSET_RESERVATION_LEASE is a nonzero literal")
}

/// Mirrors `partitions::EVICTED_RING_CAPACITY`.
pub const DEFAULT_EVICTED_RING_CAPACITY: usize = 65536;

/// Upper bound on `evicted_ring_capacity`.
///
/// The ring exists per multi-replica partition, and each retained entry pins a
/// full committed batch until the byte cap releases it to its segment, so
/// worst-case pinned memory scales with the partition count. A typo guard, not
/// a sizing endorsement.
pub const MAX_EVICTED_RING_CAPACITY: usize = 65536;

/// Mirrors `partitions::EVICTED_RING_BYTES_MAX`.
pub const DEFAULT_EVICTED_RING_BYTES_MAX: u64 = 64 * 1024 * 1024;

/// Upper bound on `evicted_ring_bytes_max`, per partition. Whichever ring cap
/// trips first evicts; this byte ceiling is the second typo guard.
pub const MAX_EVICTED_RING_BYTES: u64 = 256 * 1024 * 1024;

/// Shipped default for [`PartitionConfig::journal_memory_node_bytes_max`].
pub const DEFAULT_JOURNAL_MEMORY_NODE_BYTES_MAX: u64 = 8 * 1024 * 1024 * 1024;

fn default_journal_memory_node_bytes_max() -> IggyByteSize {
    IggyByteSize::from(DEFAULT_JOURNAL_MEMORY_NODE_BYTES_MAX)
}

/// Shipped default for [`PartitionConfig::checkpoint_idle_delay`].
pub const DEFAULT_CHECKPOINT_IDLE_DELAY: Duration = Duration::from_secs(30);

/// Shipped default for [`PartitionConfig::checkpoint_max_delay`].
pub const DEFAULT_CHECKPOINT_MAX_DELAY: Duration = Duration::from_mins(5);

const fn default_checkpoint_idle_delay() -> IggyDuration {
    IggyDuration::new(DEFAULT_CHECKPOINT_IDLE_DELAY)
}

const fn default_checkpoint_max_delay() -> IggyDuration {
    IggyDuration::new(DEFAULT_CHECKPOINT_MAX_DELAY)
}

/// Shipped default for [`PartitionConfig::wal_reload_node_bytes_max`].
pub const DEFAULT_WAL_RELOAD_NODE_BYTES_MAX: u64 = 4 * 1024 * 1024 * 1024;

fn default_wal_reload_node_bytes_max() -> IggyByteSize {
    IggyByteSize::from(DEFAULT_WAL_RELOAD_NODE_BYTES_MAX)
}

/// Shipped default for [`PartitionConfig::dedup_clients_max`]; pinned against
/// the runtime constant by a bootstrap assert.
pub const PARTITION_DEDUP_CLIENTS_DEFAULT: usize = 4096;

/// Ceiling for [`PartitionConfig::dedup_clients_max`]. A per-group budget, so
/// the ceiling bounds worst-case memory at roughly `partitions * this * 146
/// bytes`: a 112-byte slot entry plus its index-map slot.
pub const PARTITION_DEDUP_CLIENTS_CEILING: usize = 1 << 16;

/// Shipped per-kind consumer-offset cardinality limit for one partition.
///
/// Mirrors `partitions::DEFAULT_CONSUMER_OFFSETS_MAX`. The server crate pins
/// the duplicated literals because configs must not depend on partitions.
pub const PARTITION_CONSUMER_OFFSETS_DEFAULT: usize = 4096;

/// Configuration typo guard for the per-kind consumer-offset limit.
///
/// The runtime state-transfer decoder accepts `1 << 20` entries per section.
/// Keeping the configurable ceiling at one quarter leaves room for recovered
/// over-limit state while the shipped default remains much smaller.
pub const PARTITION_CONSUMER_OFFSETS_CEILING: usize = 1 << 18;

const fn default_consumer_offsets_max() -> usize {
    PARTITION_CONSUMER_OFFSETS_DEFAULT
}

/// Default of `partition.wal_bytes_max`, 256 MiB.
pub const DEFAULT_PARTITION_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
/// Smallest `partition.wal_bytes_max`: room for the retained commit-point
/// prepare and one successor of the largest size, 64 MiB plus 4 KiB each.
pub const MIN_PARTITION_WAL_BYTES_MAX: u64 = 2 * (64 * 1024 * 1024 + 4096);
/// Largest `partition.wal_bytes_max`, 4 GiB.
pub const MAX_PARTITION_WAL_BYTES_MAX: u64 = 4 * 1024 * 1024 * 1024;

fn default_wal_bytes_max() -> IggyByteSize {
    IggyByteSize::from(DEFAULT_PARTITION_WAL_BYTES_MAX)
}

fn default_repair_memory_bytes_max() -> IggyByteSize {
    const DEFAULT_REPAIR_MEMORY_BYTES_MAX: u64 = 1024 * 1024 * 1024;
    IggyByteSize::from(DEFAULT_REPAIR_MEMORY_BYTES_MAX)
}

/// Ceiling on the group-commit delay. A longer wait costs more than the
/// barrier it is meant to amortize.
pub const MAX_PARTITION_WAL_GROUP_COMMIT_DELAY_MICROS: u64 = 10_000;

const fn default_wal_group_commit_delay_micros() -> u64 {
    0
}

/// Capacity tunables for the per-partition consensus plane.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct PartitionConfig {
    /// Active WAL and pending prepare budget per persisted partition.
    /// Temporary generation rewrites may require additional disk space.
    ///
    /// It also bounds the memory of a backup that repairs an unproven log from
    /// the head down: that repair holds up to this many bytes of batches per
    /// partition, subject to the shared `repair_memory_bytes_max` cap.
    #[serde(default = "default_wal_bytes_max")]
    #[config_env(leaf)]
    pub wal_bytes_max: IggyByteSize,
    /// Node-wide allocation cap for unproven repair walks and snapshot repair tails.
    /// Exhausted walks fall back to state transfer; exhausted tails require a fresh snapshot.
    /// Normal prepare queues and state-transfer buffers have separate limits.
    #[serde(default = "default_repair_memory_bytes_max")]
    #[config_env(leaf)]
    pub repair_memory_bytes_max: IggyByteSize,
    /// Bounded wait, in microseconds, for more prepares before a persisted
    /// partition's WAL writer starts its durability barrier. Zero disables it.
    ///
    /// Spends up to this much acknowledgment latency to cut device writes: one
    /// barrier and one frontier write then cover a whole group of prepares
    /// instead of a single one. Durability is unchanged. The same barrier runs
    /// over the same bytes, later, and the quorum gate is untouched.
    ///
    /// Skipped while prepares arrive further apart than the delay, so an idle
    /// partition never waits. Earns nothing until the barrier completes faster
    /// than prepares arrive, which is where the writer stops grouping by
    /// itself. Start near the measured barrier duration.
    #[serde(default = "default_wal_group_commit_delay_micros")]
    #[config_env(leaf)]
    pub wal_group_commit_delay_micros: u64,
    /// I/O policy for segment bodies and partition WAL data files.
    #[serde(default)]
    #[config_env(leaf)]
    pub disk_io: DiskIo,
    /// Verify the checksum of batches read from segment storage. A batch that
    /// fails the check is reported, not served.
    #[serde(default = "default_validate_checksum")]
    pub validate_checksum: bool,
    /// Depth of a partition's prepare queue: how many uncommitted produce /
    /// consumer-offset ops may be in flight at once for that partition.
    /// Submits beyond it are rejected with the transient prepare-queue-full
    /// path the SDK retries. Applies to every partition; raising it multiplies
    /// pinned request-buffer memory by the partition count.
    pub prepare_queue_depth: usize,

    /// Initial capacity for session-qualified retry protection in each partition
    /// group. Live and unretired sessions occupy slots. A full table refuses new
    /// writers with `TransientNotAccepted`; existing protection is never evicted.
    /// Ended sessions release slots only after ordered retirement. The first
    /// committed operation fixes this limit, so changing configuration does not
    /// resize an existing group after restart or transfer. Must be > 0 and
    /// <= [`PARTITION_DEDUP_CLIENTS_CEILING`].
    ///
    /// Unlike `[metadata] clients_table_max`, this budget is PER GROUP, so the
    /// worst case scales with partition count: size it to the producers a
    /// single partition actually sees, not the node's client total.
    pub dedup_clients_max: usize,

    /// Distinct durable consumer-offset keys admitted per kind by one
    /// partition primary. Existing keys remain writable at the limit.
    #[serde(default = "default_consumer_offsets_max")]
    pub consumer_offsets_max: usize,

    /// Offsets claimed in the superblock ahead of the mint counter before an
    /// append, so a crash-restarted replica resumes above what it confirmed.
    /// One superblock write per block: lowering it raises the fsync rate,
    /// raising it wastes at most one block per crash. Must be <=
    /// [`MAX_OFFSET_RESERVATION_LEASE`].
    ///
    /// SINGLE-REPLICA groups only: a replicated group acks once a quorum has
    /// journaled the batch, claims nothing, and ignores this.
    ///
    /// `NonZeroU32` rather than a `u32` with a floor check: a zero lease claims
    /// nothing and would write the superblock before every append, and the type
    /// is what stops the partition-side setter from having to silently coerce it
    /// to one, a coercion that hid wiring errors the validator could not see.
    ///
    /// The serde fallback is for the providers that do NOT merge the embedded
    /// defaults: the file provider does, so a partial `[partition]` table only
    /// fails through direct deserialization or an alternate provider.
    #[serde(default = "default_offset_reservation_lease")]
    #[config_env(leaf)]
    pub offset_reservation_lease: NonZeroU32,

    /// Entries the evicted ring retains per multi-replica partition for
    /// journal repair after a peer rejoins. Larger widens the window a
    /// restarting peer can be served from the ring before falling back to
    /// bulk sync, at the cost of pinned memory per partition. Must be > 0 and
    /// <= [`MAX_EVICTED_RING_CAPACITY`]. Single-replica partitions retain
    /// nothing regardless. The entries whose batches went back to their
    /// segments have their own cap of 16384.
    pub evicted_ring_capacity: usize,

    /// Byte ceiling for the evicted ring per partition; whichever ring cap
    /// (this or [`Self::evicted_ring_capacity`]) trips first evicts. Bounds
    /// the ring memory a burst of large batches can pin. Must be > 0 and <=
    /// [`MAX_EVICTED_RING_BYTES`]. The headers of the batches that went back to
    /// their segments do not count here.
    #[config_env(leaf)]
    pub evicted_ring_bytes_max: IggyByteSize,

    /// Node-wide budget for the journal memory of all partitions: the
    /// resident ops that wait for their flush, the evicted rings, and the
    /// held state machine commands, each at its allocated size. Split evenly
    /// across the shards that own partitions, because a shard can shed only
    /// its own partitions ([`Self::journal_memory_shard_bytes_max`]). Past its
    /// share a shard releases ring batches to their segments, asks flushes
    /// through the commit point, and for what no flush covers drops the oldest
    /// ring entries and releases checkpointed commands. Every ring keeps its
    /// newest entry. Must be > 0, and must leave each shard at least 1 byte.
    #[serde(default = "default_journal_memory_node_bytes_max")]
    #[config_env(leaf)]
    pub journal_memory_node_bytes_max: IggyByteSize,

    /// A partition with an op above its WAL checkpoint comes due for a
    /// checkpoint this long after its last op, or at
    /// [`Self::checkpoint_max_delay`] after its first op since its last
    /// checkpoint, whichever comes first. A boot then loads the ops above the
    /// checkpoint only. Must be > 0 and at most the max delay.
    #[serde(default = "default_checkpoint_idle_delay")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub checkpoint_idle_delay: IggyDuration,

    /// The longest a partition that never goes quiet waits for a checkpoint
    /// after its first op since its last one. Must be > 0.
    #[serde(default = "default_checkpoint_max_delay")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub checkpoint_max_delay: IggyDuration,

    /// Node-wide cap on the partition WAL bytes above the checkpoints, which
    /// a boot loads into memory again. Split evenly across the shards that own
    /// partitions ([`Self::wal_reload_shard_bytes_max`]). Past its share a
    /// shard queues checkpoints for the partitions whose first op since their
    /// checkpoint is oldest, until the queued bytes cover the excess. Must be > 0, and
    /// must leave each shard at least 1 byte.
    #[serde(default = "default_wal_reload_node_bytes_max")]
    #[config_env(leaf)]
    pub wal_reload_node_bytes_max: IggyByteSize,

    /// Byte budget for segment payloads a SERVING shard keeps resident to
    /// answer state-transfer chunk requests, per shard (so the process-wide
    /// bound is this times the shard count).
    ///
    /// Sized for concurrent pulls, not one: at exactly one maximum segment a
    /// single receiver arming several transfers thrashes the cache by itself,
    /// and every miss re-reads and re-hashes a whole segment to serve one
    /// chunk. Must be > 0.
    #[config_env(leaf)]
    pub transfer_served_cache_bytes_max: IggyByteSize,

    /// Alloc ceiling for ONE received state-transfer artifact, per shard.
    ///
    /// A receiver holds the whole artifact resident through verify, walk and
    /// staging write, so the in-flight cap multiplies this. It must stay above
    /// the largest legal segment (`segment.size` plus the one batch a segment
    /// may overshoot it by) or legal segments are rejected deterministically.
    /// Must be > 0.
    #[config_env(leaf)]
    pub transfer_artifact_bytes_max: IggyByteSize,
}

impl Validatable<ConfigurationError> for PartitionConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        if self.disk_io == DiskIo::Direct && !cfg!(target_os = "linux") {
            eprintln!("{COMPONENT} partition.disk_io = \"direct\" requires Linux");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        self.validate_wal_and_queues()?;
        self.validate_memory_budgets()
    }
}

impl PartitionConfig {
    /// The WAL, the prepare queue and the per-partition client tables.
    fn validate_wal_and_queues(&self) -> Result<(), ConfigurationError> {
        let repair_bytes = self.repair_memory_bytes_max.as_bytes_u64();
        if repair_bytes == 0 || usize::try_from(repair_bytes).is_err() {
            eprintln!("{COMPONENT} partition.repair_memory_bytes_max must fit in usize and be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let wal_bytes = self.wal_bytes_max.as_bytes_u64();
        if !(MIN_PARTITION_WAL_BYTES_MAX..=MAX_PARTITION_WAL_BYTES_MAX).contains(&wal_bytes)
            || !wal_bytes.is_multiple_of(4096)
        {
            eprintln!(
                "{COMPONENT} partition.wal_bytes_max must be a 4 KiB multiple between {MIN_PARTITION_WAL_BYTES_MAX} and {MAX_PARTITION_WAL_BYTES_MAX} bytes"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.wal_group_commit_delay_micros > MAX_PARTITION_WAL_GROUP_COMMIT_DELAY_MICROS {
            eprintln!(
                "{COMPONENT} partition.wal_group_commit_delay_micros must not exceed {MAX_PARTITION_WAL_GROUP_COMMIT_DELAY_MICROS}"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.prepare_queue_depth == 0 {
            eprintln!("{COMPONENT} partition.prepare_queue_depth must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.prepare_queue_depth > MAX_PARTITION_PREPARE_QUEUE_DEPTH {
            eprintln!(
                "{COMPONENT} partition.prepare_queue_depth ({}) exceeds the maximum \
                 ({MAX_PARTITION_PREPARE_QUEUE_DEPTH}). The ceiling is the view-change wire, not memory: \
                 a DoViewChange describes the uncommitted suffix with one bit per op in a u128 \
                 bitset, and this depth bounds that suffix. Deeper produces entries a new \
                 primary can neither adopt nor prove dead. Lowered from 256; not raisable.",
                self.prepare_queue_depth
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.dedup_clients_max == 0 || self.dedup_clients_max > PARTITION_DEDUP_CLIENTS_CEILING {
            eprintln!(
                "{COMPONENT} partition.dedup_clients_max ({}) must be > 0 and <= \
                 {PARTITION_DEDUP_CLIENTS_CEILING}",
                self.dedup_clients_max
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.consumer_offsets_max == 0
            || self.consumer_offsets_max > PARTITION_CONSUMER_OFFSETS_CEILING
        {
            eprintln!(
                "{COMPONENT} partition.consumer_offsets_max ({}) must be > 0 and <= \
                 {PARTITION_CONSUMER_OFFSETS_CEILING}",
                self.consumer_offsets_max
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.offset_reservation_lease.get() > MAX_OFFSET_RESERVATION_LEASE {
            eprintln!(
                "{COMPONENT} partition.offset_reservation_lease ({}) exceeds the maximum \
                 ({MAX_OFFSET_RESERVATION_LEASE})",
                self.offset_reservation_lease
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// The evicted ring, the state-transfer budgets, the node-wide memory
    /// budgets and the checkpoint delays.
    fn validate_memory_budgets(&self) -> Result<(), ConfigurationError> {
        if self.evicted_ring_capacity == 0 {
            eprintln!("{COMPONENT} partition.evicted_ring_capacity must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.evicted_ring_capacity > MAX_EVICTED_RING_CAPACITY {
            eprintln!(
                "{COMPONENT} partition.evicted_ring_capacity ({}) exceeds the maximum ({MAX_EVICTED_RING_CAPACITY})",
                self.evicted_ring_capacity
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        // The FLOOR on `transfer_artifact_bytes_max` cannot live here (it needs
        // the topic's `segment_size` and the bus cap); it is enforced in the
        // `ServerConfig` validator, which is what turns that misconfiguration
        // into a boot error instead of a silent per-partition rejoin livelock.
        let served_cache = self.transfer_served_cache_bytes_max.as_bytes_u64();
        if served_cache == 0 || served_cache > MAX_TRANSFER_BYTES {
            eprintln!(
                "{COMPONENT} partition.transfer_served_cache_bytes_max ({served_cache} bytes) \
                 must be > 0 and <= {MAX_TRANSFER_BYTES} bytes"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let artifact_bytes = self.transfer_artifact_bytes_max.as_bytes_u64();
        if artifact_bytes == 0 || artifact_bytes > MAX_TRANSFER_BYTES {
            eprintln!(
                "{COMPONENT} partition.transfer_artifact_bytes_max ({artifact_bytes} bytes) \
                 must be > 0 and <= {MAX_TRANSFER_BYTES} bytes"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let ring_bytes = self.evicted_ring_bytes_max.as_bytes_u64();
        if ring_bytes == 0 {
            eprintln!("{COMPONENT} partition.evicted_ring_bytes_max must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if ring_bytes > MAX_EVICTED_RING_BYTES {
            eprintln!(
                "{COMPONENT} partition.evicted_ring_bytes_max ({ring_bytes} bytes) exceeds the maximum ({MAX_EVICTED_RING_BYTES} bytes)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.journal_memory_node_bytes_max.as_bytes_u64() == 0 {
            eprintln!("{COMPONENT} partition.journal_memory_node_bytes_max must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.checkpoint_max_delay.is_zero() {
            eprintln!("{COMPONENT} partition.checkpoint_max_delay must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.checkpoint_idle_delay.is_zero()
            || self.checkpoint_idle_delay.get_duration() > self.checkpoint_max_delay.get_duration()
        {
            eprintln!(
                "{COMPONENT} partition.checkpoint_idle_delay ({}) must be > 0 and at most \
                 partition.checkpoint_max_delay ({})",
                self.checkpoint_idle_delay, self.checkpoint_max_delay
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.wal_reload_node_bytes_max.as_bytes_u64() == 0 {
            eprintln!("{COMPONENT} partition.wal_reload_node_bytes_max must be > 0");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
}

impl PartitionConfig {
    /// The part of [`Self::journal_memory_node_bytes_max`] that each of
    /// `shards` shards sheds its rings against.
    #[must_use]
    pub fn journal_memory_shard_bytes_max(&self, shards: u16) -> u64 {
        self.journal_memory_node_bytes_max.as_bytes_u64() / u64::from(shards).max(1)
    }

    /// The part of [`Self::wal_reload_node_bytes_max`] that each of `shards`
    /// shards queues checkpoints against.
    #[must_use]
    pub fn wal_reload_shard_bytes_max(&self, shards: u16) -> u64 {
        self.wal_reload_node_bytes_max.as_bytes_u64() / u64::from(shards).max(1)
    }
}

const fn default_validate_checksum() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_partition_disk_io_when_loading_should_default_to_buffered_and_require_linux_for_direct()
     {
        let mut table: serde_json::Value = serde_json::from_str(&partial_table(None)).unwrap();
        let omitted: PartitionConfig = serde_json::from_value(table.clone()).unwrap();
        assert_eq!(omitted.disk_io, DiskIo::Buffered);
        assert_eq!(PartitionConfig::default().disk_io, DiskIo::Buffered);
        table["disk_io"] = "direct".into();
        let direct: PartitionConfig = serde_json::from_value(table.clone()).unwrap();
        assert_eq!(direct.disk_io, DiskIo::Direct);
        assert_eq!(direct.validate().is_ok(), cfg!(target_os = "linux"));
        table["disk_io"] = "auto".into();
        assert!(serde_json::from_value::<PartitionConfig>(table).is_err());
    }

    #[test]
    fn wal_capacity_requires_aligned_bounds_and_defaults_when_omitted() {
        for bytes in [
            0,
            MIN_PARTITION_WAL_BYTES_MAX - 4096,
            MIN_PARTITION_WAL_BYTES_MAX + 1,
            MAX_PARTITION_WAL_BYTES_MAX + 4096,
        ] {
            let config = PartitionConfig {
                wal_bytes_max: IggyByteSize::from(bytes),
                ..PartitionConfig::default()
            };
            assert!(config.validate().is_err(), "accepted WAL capacity {bytes}");
        }
        for bytes in [
            MIN_PARTITION_WAL_BYTES_MAX,
            DEFAULT_PARTITION_WAL_BYTES_MAX,
            MAX_PARTITION_WAL_BYTES_MAX,
        ] {
            let config = PartitionConfig {
                wal_bytes_max: IggyByteSize::from(bytes),
                ..PartitionConfig::default()
            };
            assert!(config.validate().is_ok());
        }
        let config: PartitionConfig = serde_json::from_str(&partial_table(None)).unwrap();
        assert_eq!(
            config.wal_bytes_max.as_bytes_u64(),
            DEFAULT_PARTITION_WAL_BYTES_MAX
        );
    }

    #[test]
    fn given_a_repair_memory_limit_when_loading_config_should_preserve_overrides_and_reject_zero() {
        const CUSTOM_BYTES: u64 = 8 * 1024 * 1024;
        let omitted: PartitionConfig = serde_json::from_str(&partial_table(None)).unwrap();
        assert_eq!(
            omitted.repair_memory_bytes_max,
            PartitionConfig::default().repair_memory_bytes_max,
            "older configuration files use the shipped node-wide limit"
        );
        let mut config = PartitionConfig {
            repair_memory_bytes_max: IggyByteSize::from(CUSTOM_BYTES),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_ok());
        let restored: PartitionConfig =
            serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
        assert_eq!(
            restored.repair_memory_bytes_max.as_bytes_u64(),
            CUSTOM_BYTES
        );
        config.repair_memory_bytes_max = IggyByteSize::from(0_u64);
        assert!(
            config.validate().is_err(),
            "a zero repair budget must fail validation"
        );
    }

    #[test]
    fn default_impl_validates() {
        // `Default` reads the shipped config.toml; the pristine deployment
        // must validate.
        assert!(PartitionConfig::default().validate().is_ok());
    }

    /// The shipped TOML strings are the only thing an operator sees, and nothing
    /// else ties them to the constants the code sizes itself against -- a
    /// decimal/binary slip ("1088 MB" for 1088 MiB) parses fine and ships a cap
    /// BELOW the largest legal segment, which livelocks a rejoin per partition.
    #[test]
    fn shipped_transfer_defaults_match_the_runtime_constants() {
        let config = PartitionConfig::default();
        assert_eq!(
            config.transfer_artifact_bytes_max.as_bytes_u64(),
            DEFAULT_TRANSFER_ARTIFACT_BYTES_MAX,
            "config.toml transfer_artifact_bytes_max drifted from the runtime default"
        );
        assert_eq!(
            config.transfer_served_cache_bytes_max.as_bytes_u64(),
            DEFAULT_TRANSFER_SERVED_CACHE_BYTES_MAX,
            "config.toml transfer_served_cache_bytes_max drifted from the runtime default"
        );
    }

    #[test]
    fn shipped_dedup_default_matches_the_runtime_constant() {
        assert_eq!(
            PartitionConfig::default().dedup_clients_max,
            PARTITION_DEDUP_CLIENTS_DEFAULT,
            "config.toml dedup_clients_max drifted from the runtime default"
        );
    }

    #[test]
    fn shipped_consumer_offsets_default_matches_constant() {
        assert_eq!(
            PartitionConfig::default().consumer_offsets_max,
            PARTITION_CONSUMER_OFFSETS_DEFAULT
        );
    }

    #[test]
    fn rejects_out_of_range_consumer_offsets_max() {
        for value in [0, PARTITION_CONSUMER_OFFSETS_CEILING + 1] {
            let config = PartitionConfig {
                consumer_offsets_max: value,
                ..PartitionConfig::default()
            };
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn accepts_consumer_offsets_max_at_ceiling() {
        let config = PartitionConfig {
            consumer_offsets_max: PARTITION_CONSUMER_OFFSETS_CEILING,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_out_of_range_dedup_clients_max() {
        for value in [0, PARTITION_DEDUP_CLIENTS_CEILING + 1] {
            let config = PartitionConfig {
                dedup_clients_max: value,
                ..PartitionConfig::default()
            };
            assert!(
                config.validate().is_err(),
                "dedup_clients_max {value} must be rejected"
            );
        }
    }

    #[test]
    fn rejects_zero_prepare_queue_depth() {
        let config = PartitionConfig {
            prepare_queue_depth: 0,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_prepare_queue_depth_above_ceiling() {
        let config = PartitionConfig {
            prepare_queue_depth: MAX_PARTITION_PREPARE_QUEUE_DEPTH + 1,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn accepts_prepare_queue_depth_at_ceiling() {
        let config = PartitionConfig {
            prepare_queue_depth: MAX_PARTITION_PREPARE_QUEUE_DEPTH,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    fn lease(value: u32) -> NonZeroU32 {
        NonZeroU32::new(value).expect("a nonzero test lease")
    }

    /// A `[partition]` table as an alternate provider hands it over: every other
    /// field present, the lease optional.
    fn partial_table(lease: Option<u32>) -> String {
        let entry = lease.map_or_else(String::new, |lease| {
            format!(r#""offset_reservation_lease": {lease},"#)
        });
        format!(
            r#"{{"prepare_queue_depth": 32, {entry}
               "dedup_clients_max": 4096,
               "evicted_ring_capacity": 4096,
               "evicted_ring_bytes_max": "16 MiB",
               "transfer_served_cache_bytes_max": "64 MiB",
               "transfer_artifact_bytes_max": "64 MiB"}}"#
        )
    }

    /// The floor is the type's, so a zero cannot be constructed to validate --
    /// it is refused at deserialization instead.
    #[test]
    fn rejects_zero_offset_reservation_lease_at_deserialization() {
        let error = serde_json::from_str::<PartitionConfig>(&partial_table(Some(0)))
            .expect_err("a zero lease reserves nothing and must not deserialize");
        assert!(
            error.to_string().contains("nonzero"),
            "the refusal must name the constraint, got {error}"
        );
    }

    /// The providers that do not merge the embedded defaults hand over a partial
    /// table, which must still deserialize.
    #[test]
    fn given_a_table_without_the_lease_when_deserialized_should_fall_back_to_the_default() {
        let config = serde_json::from_str::<PartitionConfig>(&partial_table(None))
            .expect("a table omitting the lease must deserialize");
        assert_eq!(
            config.offset_reservation_lease.get(),
            DEFAULT_OFFSET_RESERVATION_LEASE
        );
        assert_eq!(
            config.consumer_offsets_max,
            PARTITION_CONSUMER_OFFSETS_DEFAULT
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_offset_reservation_lease_above_ceiling() {
        let config = PartitionConfig {
            offset_reservation_lease: lease(MAX_OFFSET_RESERVATION_LEASE + 1),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn accepts_offset_reservation_lease_at_ceiling() {
        let config = PartitionConfig {
            offset_reservation_lease: lease(MAX_OFFSET_RESERVATION_LEASE),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_zero_evicted_ring_capacity() {
        let config = PartitionConfig {
            evicted_ring_capacity: 0,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_evicted_ring_capacity_above_ceiling() {
        let config = PartitionConfig {
            evicted_ring_capacity: MAX_EVICTED_RING_CAPACITY + 1,
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_checkpoint_delays_when_loading_config_should_default_when_omitted_and_reject_bad_pairs()
     {
        let omitted: PartitionConfig = serde_json::from_str(&partial_table(None)).unwrap();
        assert_eq!(
            omitted.checkpoint_idle_delay.get_duration(),
            DEFAULT_CHECKPOINT_IDLE_DELAY,
            "older configuration files use the shipped idle delay"
        );
        assert_eq!(
            omitted.checkpoint_max_delay.get_duration(),
            DEFAULT_CHECKPOINT_MAX_DELAY,
            "older configuration files use the shipped max delay"
        );
        let names = crate::server_config::server::ServerConfig::all_env_var_names();
        for name in [
            "IGGY_PARTITION_CHECKPOINT_IDLE_DELAY",
            "IGGY_PARTITION_CHECKPOINT_MAX_DELAY",
        ] {
            assert!(names.contains(&name), "missing {name}");
        }
        let shipped = PartitionConfig::default();
        assert_eq!(
            (
                shipped.checkpoint_idle_delay.get_duration(),
                shipped.checkpoint_max_delay.get_duration()
            ),
            (DEFAULT_CHECKPOINT_IDLE_DELAY, DEFAULT_CHECKPOINT_MAX_DELAY),
            "config.toml and the serde defaults ship the same delays"
        );

        let parsed: PartitionConfig = serde_json::from_str(&partial_table(None).replace(
            r#""prepare_queue_depth": 32,"#,
            r#""prepare_queue_depth": 32, "checkpoint_idle_delay": "2 s", "checkpoint_max_delay": "1 min","#,
        ))
        .unwrap();
        assert_eq!(
            parsed.checkpoint_idle_delay.get_duration(),
            Duration::from_secs(2)
        );
        assert_eq!(
            parsed.checkpoint_max_delay.get_duration(),
            Duration::from_secs(60)
        );
        assert!(parsed.validate().is_ok());

        let delays = |idle: &str, max: &str| PartitionConfig {
            checkpoint_idle_delay: idle.parse().unwrap(),
            checkpoint_max_delay: max.parse().unwrap(),
            ..PartitionConfig::default()
        };
        assert!(delays("5 min", "5 min").validate().is_ok(), "equal delays");
        assert!(delays("0", "5 min").validate().is_err(), "zero idle delay");
        assert!(
            delays("disabled", "5 min").validate().is_err(),
            "disabled idle delay"
        );
        assert!(delays("30 s", "0").validate().is_err(), "zero max delay");
        assert!(
            delays("6 min", "5 min").validate().is_err(),
            "idle above max"
        );
    }

    #[test]
    fn given_a_node_ring_budget_when_loading_config_should_default_when_omitted_and_reject_zero() {
        let omitted: PartitionConfig = serde_json::from_str(&partial_table(None)).unwrap();
        assert_eq!(
            omitted.journal_memory_node_bytes_max.as_bytes_u64(),
            DEFAULT_JOURNAL_MEMORY_NODE_BYTES_MAX,
            "older configuration files use the shipped node-wide budget"
        );
        assert_eq!(
            PartitionConfig::default()
                .journal_memory_node_bytes_max
                .as_bytes_u64(),
            DEFAULT_JOURNAL_MEMORY_NODE_BYTES_MAX,
            "config.toml and the serde default ship the same budget"
        );
        let config = PartitionConfig {
            journal_memory_node_bytes_max: IggyByteSize::from(0_u64),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_a_node_reload_budget_when_loading_config_should_default_split_and_reject_zero() {
        const NODE_BYTES: u64 = 1024;
        let omitted: PartitionConfig = serde_json::from_str(&partial_table(None)).unwrap();
        assert_eq!(
            omitted.wal_reload_node_bytes_max.as_bytes_u64(),
            DEFAULT_WAL_RELOAD_NODE_BYTES_MAX,
            "older configuration files use the shipped reload budget"
        );
        assert_eq!(
            PartitionConfig::default()
                .wal_reload_node_bytes_max
                .as_bytes_u64(),
            DEFAULT_WAL_RELOAD_NODE_BYTES_MAX,
            "config.toml and the serde default ship the same budget"
        );
        assert!(
            crate::server_config::server::ServerConfig::all_env_var_names()
                .contains(&"IGGY_PARTITION_WAL_RELOAD_NODE_BYTES_MAX")
        );
        let config = |bytes: u64| PartitionConfig {
            wal_reload_node_bytes_max: IggyByteSize::from(bytes),
            ..PartitionConfig::default()
        };
        assert!(config(0).validate().is_err());
        assert_eq!(
            config(NODE_BYTES).wal_reload_shard_bytes_max(4),
            NODE_BYTES / 4
        );
        assert_eq!(config(NODE_BYTES).wal_reload_shard_bytes_max(2048), 0);
    }

    #[test]
    fn given_a_node_ring_budget_when_split_should_give_each_shard_an_equal_share() {
        const NODE_BYTES: u64 = 1024;
        let config = PartitionConfig {
            journal_memory_node_bytes_max: IggyByteSize::from(NODE_BYTES),
            ..PartitionConfig::default()
        };
        assert_eq!(config.journal_memory_shard_bytes_max(1), NODE_BYTES);
        assert_eq!(config.journal_memory_shard_bytes_max(4), NODE_BYTES / 4);
        assert_eq!(
            config.journal_memory_shard_bytes_max(2048),
            0,
            "more shards than bytes leaves a share of nothing"
        );
    }

    #[test]
    fn rejects_zero_evicted_ring_bytes_max() {
        let config = PartitionConfig {
            evicted_ring_bytes_max: IggyByteSize::from(0_u64),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_evicted_ring_bytes_max_above_ceiling() {
        let config = PartitionConfig {
            evicted_ring_bytes_max: IggyByteSize::from(MAX_EVICTED_RING_BYTES + 1),
            ..PartitionConfig::default()
        };
        assert!(config.validate().is_err());
    }
}
