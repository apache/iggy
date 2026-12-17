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

//! Sharding config: the full thread-per-core + bus surface, with
//! defaults read from the embedded `core/server/config.toml`.

use std::time::Duration;

use iggy_common::{IggyByteSize, IggyDuration, MAX_DEFERRED_POLL_WAIT_US, Validatable};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use server_common::sharding::PARTITION_IO_CAPACITY_MAX;

use super::defaults::SERVER_CONFIG;
use crate::ConfigurationError;
use crate::common::validators::validate_cpu_allocation;
use configs::{ConfigEnv, DisplayFromStrOrNumber};

// Re-exported so callers reach these through `configs::sharding::*`
// alongside the rest of the section.
pub use cpu_allocation::{CpuAllocation, NumaConfig};

/// Maximum permitted capacity of an inbox or completion lane on each shard.
///
/// Channels are allocated at boot, so a runaway value can exhaust memory.
/// `1 << 20` (~1M frames) is several orders of magnitude above any
/// realistic backpressure target and still fits comfortably in process
/// address space.
pub const INBOX_CAPACITY_MAX: usize = 1 << 20;

/// Hard upper bound on `shutdown_drain_timeout`.
///
/// A drain that never completes wedges process exit; capping at 10 minutes
/// guarantees the watchdog eventually force-tears the bus even with a
/// pathological config typo.
pub const SHUTDOWN_DRAIN_TIMEOUT_MAX: Duration = Duration::from_secs(600);

/// Hard upper bound on `shutdown_poll_interval`. A poll interval longer
/// than the drain timeout makes the flag effectively unobservable; cap
/// at 5s so Ctrl-C latency stays bounded regardless of config.
pub const SHUTDOWN_POLL_INTERVAL_MAX: Duration = Duration::from_secs(5);

/// Hard upper bound on `shutdown_primary_handoff_timeout`. The handoff runs
/// before the shutdown flag flips, so nothing else bounds a typo here.
pub const SHUTDOWN_PRIMARY_HANDOFF_TIMEOUT_MAX: Duration = Duration::from_secs(600);

/// Hard upper bound on `shutdown_join_timeout`. Comfortably above the
/// drain cap so a full drain always fits inside the join budget, while
/// still guaranteeing process exit against a pathological config typo.
pub const SHUTDOWN_JOIN_TIMEOUT_MAX: Duration = Duration::from_mins(15);

/// Hard upper bound on `reconcile_periodic_interval`.
///
/// A tick longer than ~30s makes post-failure recovery latency
/// operator-visible; the cap reins in pathological typos without disturbing
/// reasonable production values.
pub const RECONCILE_PERIODIC_INTERVAL_MAX: Duration = Duration::from_secs(30);

/// Hard upper bound on `deferred_poll_max_inflight_bytes`, the read memory
/// that each shard can reserve for deferred polls.
pub const DEFERRED_POLL_INFLIGHT_BYTES_MAX: u64 = 1024 * 1024 * 1024;

// Every omitted field falls back to the frozen `Default`, so a partial
// `[sharding]` table resolves each key independently instead of
// failing on the first missing one (parity with the legacy type).
/// The `[sharding]` section: the shard threads, their channels, polls and
/// shutdown budgets.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(default)]
pub struct ShardingConfig {
    /// The CPU cores that get a shard: `all`, a count, a range such as
    /// `5..8`, or a NUMA setting such as `numa:auto`.
    #[serde(default)]
    #[config_env(leaf)]
    pub cpu_allocation: CpuAllocation,
    /// Whether shard threads are pinned to dedicated CPU cores
    /// (`sched_setaffinity`). Pinning maximizes cache locality when this
    /// server owns its cores (dedicated host, `numa:` allocations). Set to
    /// `false` when the server shares cores with other workloads — e.g. a
    /// multi-tenant host slicing CPU via cgroup quotas — where every process
    /// pinning to the same low-numbered cores would pile onto one core while
    /// the rest sit idle; unpinned shards let the kernel scheduler place
    /// threads freely within the allowed set. With a NUMA-aware allocation,
    /// `false` drops both the CPU and memory-node bindings (and logs a
    /// warning, since NUMA placement without pinning is meaningless).
    pub pin_cores: bool,
    /// Per-shard inter-shard inbox channel capacity (the main lane:
    /// consensus frames, connection setup, reconcile wakes). Bounded by
    /// design; drops of consensus frames on a full inbox are recovered by
    /// VSR retransmit. Size against the consensus working set per shard.
    pub inbox_capacity: usize,
    /// Capacity of the reply lane: the separate bounded channel carrying
    /// cross-shard client `Reply` forwards, whose drops are terminal (no
    /// in-protocol retransmit; the client never receives the reply). Split
    /// from [`Self::inbox_capacity`] so a consensus burst cannot evict
    /// reply forwards and each lane is sized for its own worst case: this
    /// one against peak client-reply fan-out per shard.
    pub reply_inbox_capacity: usize,
    /// Maximum number of running disk polls plus queued completions per shard.
    /// A read reserves a slot before I/O and retains it until the owner dequeues
    /// or discards its result, including after a requester timeout. Exhaustion
    /// rejects new disk polls before I/O. Main and reply inbox traffic uses
    /// separate capacity. This counts operations, not retained message bytes.
    pub poll_completion_capacity: usize,
    /// Active partition file jobs and results awaiting owner acceptance.
    pub partition_io_capacity: usize,
    /// Retained job allocations, resolved at boot against the largest legal record.
    /// Omission selects the single-job minimum, slightly above 4 GiB per shard.
    /// This is an admission ceiling; memory is allocated only for admitted jobs.
    /// Config validation checks representability; boot checks the minimum against
    /// the compiled file-job layout.
    #[config_env(leaf)]
    pub partition_io_bytes_max: Option<IggyByteSize>,
    /// Longest wait of a deferred poll or readiness wait. A longer requested
    /// wait is shortened to it. At most 10 minutes.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub deferred_poll_max_wait: IggyDuration,
    /// Deferred polls and readiness waits parked on one shard. A request
    /// above the limit is refused with a retryable error.
    pub deferred_poll_max_pending: usize,
    /// The part of [`Self::deferred_poll_max_pending`] that one session may
    /// hold. An HTTP request without a binary session counts against its user.
    pub deferred_poll_max_pending_per_session: usize,
    /// The most disk bytes that one deferred poll reserves for its read: three
    /// times its `max_bytes`, or what its count selects when that is less, one
    /// message completes it and it does not start at a timestamp, and at
    /// least three times the largest disk chunk (1 MiB), up to this value.
    /// Its reply carries no more than this value, unless the first message
    /// alone is wider.
    #[config_env(leaf)]
    pub deferred_poll_max_read_bytes: IggyByteSize,
    /// Disk bytes that the deferred reads of one shard reserve together. A
    /// read that finds no room waits for one. At most 1 GiB.
    #[config_env(leaf)]
    pub deferred_poll_max_inflight_bytes: IggyByteSize,
    /// Wall-clock budget for a single shard's bus drain on shutdown.
    /// Drives `IggyMessageBus::shutdown(..)` from the per-shard watchdog
    /// and the parallel-join survivor path. Sized larger than typical
    /// TCP RTT times in-flight write-batch so writers receive their full
    /// last `write_vectored_all` budget before the connection registry
    /// force-tears the bus. Slow-fsync hosts may need to extend this past
    /// the default; the cap is `SHUTDOWN_DRAIN_TIMEOUT_MAX` so a config
    /// typo cannot wedge process exit.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub shutdown_drain_timeout: IggyDuration,
    /// Poll cadence for the cross-thread shutdown flag and for the
    /// `await_metadata_bundle` / `broadcast_metadata_bundle` poll loops.
    /// Trades off Ctrl-C latency against idle wakeup cost; the default
    /// keeps shutdown observably prompt without measurable scheduler
    /// overhead. Capped at `SHUTDOWN_POLL_INTERVAL_MAX` so the flag
    /// remains effectively observable regardless of config.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub shutdown_poll_interval: IggyDuration,
    /// Longest time a clustered node hands off the partitions it leads
    /// before the shutdown flag flips. Runs ahead of the drain and outside
    /// `shutdown_join_timeout`. Zero skips the handoff, and so do
    /// "disabled", "none" and "unlimited", which also parse as zero. At most
    /// [`SHUTDOWN_PRIMARY_HANDOFF_TIMEOUT_MAX`].
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub shutdown_primary_handoff_timeout: IggyDuration,
    /// Hard wall-clock deadline for joining shard threads at process
    /// exit. A shard whose pump or listener wedges past this budget is
    /// abandoned with an error log instead of blocking exit forever.
    /// Must be at least `shutdown_drain_timeout` (abandoning a shard
    /// mid-drain would interrupt its WAL fsync / replica drain) and at
    /// most [`SHUTDOWN_JOIN_TIMEOUT_MAX`].
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub shutdown_join_timeout: IggyDuration,
    /// Tick cadence for the partition reconciliation loop. The reconciler
    /// also wakes immediately on every `LifecycleFrame::MetadataCommitTick`
    /// from shard 0. The tick retries partitions that a pass left unfinished
    /// (a backed-off build, an incomplete trim), checks local changes that no
    /// commit announces, ages parked requests, and covers dropped wake-ups
    /// (the wake channel is capacity-1). Values above
    /// [`RECONCILE_PERIODIC_INTERVAL_MAX`] are rejected by the validator.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub reconcile_periodic_interval: IggyDuration,
}

impl Default for ShardingConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and its integers are small and non-negative"
    )]
    fn default() -> Self {
        Self {
            cpu_allocation: CpuAllocation::default(),
            pin_cores: SERVER_CONFIG.sharding.pin_cores,
            inbox_capacity: SERVER_CONFIG.sharding.inbox_capacity as usize,
            reply_inbox_capacity: SERVER_CONFIG.sharding.reply_inbox_capacity as usize,
            poll_completion_capacity: SERVER_CONFIG.sharding.poll_completion_capacity as usize,
            partition_io_capacity: SERVER_CONFIG.sharding.partition_io_capacity as usize,
            partition_io_bytes_max: None,
            deferred_poll_max_wait: SERVER_CONFIG
                .sharding
                .deferred_poll_max_wait
                .parse()
                .unwrap(),
            deferred_poll_max_pending: SERVER_CONFIG.sharding.deferred_poll_max_pending as usize,
            deferred_poll_max_pending_per_session: SERVER_CONFIG
                .sharding
                .deferred_poll_max_pending_per_session
                as usize,
            deferred_poll_max_read_bytes: SERVER_CONFIG
                .sharding
                .deferred_poll_max_read_bytes
                .parse()
                .unwrap(),
            deferred_poll_max_inflight_bytes: SERVER_CONFIG
                .sharding
                .deferred_poll_max_inflight_bytes
                .parse()
                .unwrap(),
            shutdown_drain_timeout: SERVER_CONFIG
                .sharding
                .shutdown_drain_timeout
                .parse()
                .unwrap(),
            shutdown_poll_interval: SERVER_CONFIG
                .sharding
                .shutdown_poll_interval
                .parse()
                .unwrap(),
            shutdown_primary_handoff_timeout: SERVER_CONFIG
                .sharding
                .shutdown_primary_handoff_timeout
                .parse()
                .unwrap(),
            shutdown_join_timeout: SERVER_CONFIG
                .sharding
                .shutdown_join_timeout
                .parse()
                .unwrap(),
            reconcile_periodic_interval: SERVER_CONFIG
                .sharding
                .reconcile_periodic_interval
                .parse()
                .unwrap(),
        }
    }
}

impl Validatable<ConfigurationError> for ShardingConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        self.validate_channel_capacities()?;
        self.validate_deferred_polls()?;
        self.validate_shutdown_and_reconcile_timers()?;
        validate_cpu_allocation(&self.cpu_allocation, self.pin_cores)
    }
}

impl ShardingConfig {
    /// The per-shard channels and lanes, which each shard preallocates.
    fn validate_channel_capacities(&self) -> Result<(), ConfigurationError> {
        if self.partition_io_capacity == 0 || self.partition_io_capacity > PARTITION_IO_CAPACITY_MAX
        {
            eprintln!(
                "Invalid sharding.partition_io_capacity: {} must be in 1..={PARTITION_IO_CAPACITY_MAX}",
                self.partition_io_capacity
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if let Some(bytes) = self.partition_io_bytes_max
            && (bytes.as_bytes_u64() == 0 || bytes.as_bytes_u64() > isize::MAX as u64)
        {
            eprintln!(
                "Invalid sharding.partition_io_bytes_max: {} bytes must be in 1..={}",
                bytes.as_bytes_u64(),
                isize::MAX
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.inbox_capacity == 0 {
            eprintln!(
                "Invalid sharding configuration: inbox_capacity must be > 0 (crossfire silently \
                 rounds 0 to 1, masking config errors)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.inbox_capacity > INBOX_CAPACITY_MAX {
            eprintln!(
                "Invalid sharding configuration: inbox_capacity {} exceeds the {} cap (each \
                 shard preallocates a channel of this size; oversizing here OOMs the process at \
                 boot)",
                self.inbox_capacity, INBOX_CAPACITY_MAX
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.reply_inbox_capacity == 0 {
            eprintln!(
                "Invalid sharding configuration: reply_inbox_capacity must be > 0 (crossfire \
                 silently rounds 0 to 1, masking config errors)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.reply_inbox_capacity > INBOX_CAPACITY_MAX {
            eprintln!(
                "Invalid sharding configuration: reply_inbox_capacity {} exceeds the {} cap \
                 (each shard preallocates a channel of this size; oversizing here OOMs the \
                 process at boot)",
                self.reply_inbox_capacity, INBOX_CAPACITY_MAX
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.poll_completion_capacity == 0 {
            eprintln!(
                "Invalid sharding configuration: poll_completion_capacity must be > 0 \
                 (each disk poll must reserve a completion slot before I/O)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if self.poll_completion_capacity > INBOX_CAPACITY_MAX {
            eprintln!(
                "Invalid sharding configuration: poll_completion_capacity {} exceeds the {} \
                 cap (each shard preallocates a completion lane of this size)",
                self.poll_completion_capacity, INBOX_CAPACITY_MAX
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// The limits of polls that wait for data.
    fn validate_deferred_polls(&self) -> Result<(), ConfigurationError> {
        let max_wait = IggyDuration::from(Duration::from_micros(MAX_DEFERRED_POLL_WAIT_US));
        if self.deferred_poll_max_wait.is_zero()
            || self.deferred_poll_max_wait.get_duration() > max_wait.get_duration()
        {
            eprintln!(
                "Invalid sharding.deferred_poll_max_wait: {} must be above 0 and at most {max_wait}",
                self.deferred_poll_max_wait
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let pending = self.deferred_poll_max_pending;
        if pending == 0 || pending > INBOX_CAPACITY_MAX {
            eprintln!(
                "Invalid sharding.deferred_poll_max_pending: {pending} must be in 1..={INBOX_CAPACITY_MAX}"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let per_session = self.deferred_poll_max_pending_per_session;
        if per_session == 0 || per_session > pending {
            eprintln!(
                "Invalid sharding.deferred_poll_max_pending_per_session: {per_session} must be in \
                 1..={pending} (deferred_poll_max_pending)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let read_bytes = self.deferred_poll_max_read_bytes.as_bytes_u64();
        let inflight_bytes = self.deferred_poll_max_inflight_bytes.as_bytes_u64();
        if read_bytes == 0 || read_bytes > inflight_bytes {
            eprintln!(
                "Invalid sharding.deferred_poll_max_read_bytes: {read_bytes} bytes must be in \
                 1..={inflight_bytes} (deferred_poll_max_inflight_bytes)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if inflight_bytes > DEFERRED_POLL_INFLIGHT_BYTES_MAX {
            eprintln!(
                "Invalid sharding.deferred_poll_max_inflight_bytes: {inflight_bytes} bytes must be \
                 at most {DEFERRED_POLL_INFLIGHT_BYTES_MAX}"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// The shutdown budgets and the periodic reconcile tick.
    fn validate_shutdown_and_reconcile_timers(&self) -> Result<(), ConfigurationError> {
        let drain = self.shutdown_drain_timeout.get_duration();
        if drain.is_zero() {
            eprintln!(
                "Invalid sharding configuration: shutdown_drain_timeout must be > 0 (a zero \
                 budget force-tears the bus mid-WAL-fsync on every shutdown)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if drain > SHUTDOWN_DRAIN_TIMEOUT_MAX {
            eprintln!(
                "Invalid sharding configuration: shutdown_drain_timeout {drain:?} exceeds the {SHUTDOWN_DRAIN_TIMEOUT_MAX:?} \
                 cap (an unbounded drain wedges process exit on bus stall)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let poll = self.shutdown_poll_interval.get_duration();
        if poll.is_zero() {
            eprintln!(
                "Invalid sharding configuration: shutdown_poll_interval must be > 0 (a zero \
                 cadence busy-loops every shard's watchdog and metadata-handoff poller)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if poll > SHUTDOWN_POLL_INTERVAL_MAX {
            eprintln!(
                "Invalid sharding configuration: shutdown_poll_interval {poll:?} exceeds the {SHUTDOWN_POLL_INTERVAL_MAX:?} \
                 cap (a coarse cadence stalls Ctrl-C handling and metadata handoff abort)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if poll > drain {
            eprintln!(
                "Invalid sharding configuration: shutdown_poll_interval {poll:?} must be <= \
                 shutdown_drain_timeout {drain:?} (a poll cadence coarser than the drain budget makes \
                 the shutdown flag effectively unobservable)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let handoff = self.shutdown_primary_handoff_timeout.get_duration();
        if handoff > SHUTDOWN_PRIMARY_HANDOFF_TIMEOUT_MAX {
            eprintln!(
                "Invalid sharding configuration: shutdown_primary_handoff_timeout {handoff:?} exceeds the \
                 {SHUTDOWN_PRIMARY_HANDOFF_TIMEOUT_MAX:?} cap (the handoff runs before the shutdown starts, so a long one delays process \
                 exit)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let join = self.shutdown_join_timeout.get_duration();
        if join < drain {
            eprintln!(
                "Invalid sharding configuration: shutdown_join_timeout {join:?} must be >= \
                 shutdown_drain_timeout {drain:?} (a join budget shorter than the drain abandons \
                 shards mid-drain, interrupting the WAL fsync / replica drain)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if join > SHUTDOWN_JOIN_TIMEOUT_MAX {
            eprintln!(
                "Invalid sharding configuration: shutdown_join_timeout {join:?} exceeds the {SHUTDOWN_JOIN_TIMEOUT_MAX:?} \
                 cap (an unbounded join budget wedges process exit on a stuck shard)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        let reconcile = self.reconcile_periodic_interval.get_duration();
        if reconcile.is_zero() {
            eprintln!(
                "Invalid sharding configuration: reconcile_periodic_interval resolves to zero. \
                 Note that \"0\", \"none\", \"unlimited\", and \"disabled\" all parse to zero. The \
                 periodic reconcile tick is a safety net for dropped commit-wakes and cannot be \
                 turned off; set a positive duration (default \"1s\", max {RECONCILE_PERIODIC_INTERVAL_MAX:?})."
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if reconcile > RECONCILE_PERIODIC_INTERVAL_MAX {
            eprintln!(
                "Invalid sharding configuration: reconcile_periodic_interval {reconcile:?} exceeds the \
                 {RECONCILE_PERIODIC_INTERVAL_MAX:?} cap (a long tick makes post-failure convergence latency operator-visible)"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server_config::server::ServerConfig;
    use figment::Figment;
    use figment::providers::{Format, Toml};

    #[test]
    fn defaults_validate() {
        assert!(ShardingConfig::default().validate().is_ok());
    }

    #[test]
    fn partition_io_limits_preserve_omission_and_accept_explicit_env_mappings() {
        let omitted: ShardingConfig = Figment::new()
            .merge(Toml::string("inbox_capacity = 7"))
            .extract()
            .unwrap();
        assert_eq!(omitted.partition_io_capacity, 16);
        assert_eq!(omitted.partition_io_bytes_max, None);

        let configured: ShardingConfig = Figment::new()
            .merge(Toml::string(
                "partition_io_capacity = 3\npartition_io_bytes_max = \"8 GiB\"",
            ))
            .extract()
            .unwrap();
        assert_eq!(configured.partition_io_capacity, 3);
        assert_eq!(
            configured.partition_io_bytes_max,
            Some(IggyByteSize::from(8 * 1024 * 1024 * 1024))
        );
        assert!(configured.validate().is_ok());
        let mappings = <ShardingConfig as configs::ConfigEnvMappings>::env_mappings();
        for name in ["PARTITION_IO_CAPACITY", "PARTITION_IO_BYTES_MAX"] {
            assert!(mappings.iter().any(|mapping| mapping.env_name == name));
        }
        for (capacity, bytes) in [
            (0, None),
            (PARTITION_IO_CAPACITY_MAX + 1, None),
            (1, Some(IggyByteSize::from(0))),
            (1, Some(IggyByteSize::from(u64::MAX))),
        ] {
            let invalid = ShardingConfig {
                partition_io_capacity: capacity,
                partition_io_bytes_max: bytes,
                ..ShardingConfig::default()
            };
            assert!(
                invalid.validate().is_err(),
                "capacity={capacity}, bytes={bytes:?}"
            );
        }
    }

    #[test]
    fn given_invalid_poll_completion_capacity_when_validated_should_reject() {
        for capacity in [0, INBOX_CAPACITY_MAX + 1] {
            let config = ShardingConfig {
                poll_completion_capacity: capacity,
                ..ShardingConfig::default()
            };
            assert!(config.validate().is_err(), "accepted capacity {capacity}");
        }
    }

    #[test]
    fn given_poll_completion_capacity_at_boundaries_when_validated_should_accept() {
        for capacity in [1, INBOX_CAPACITY_MAX] {
            let config = ShardingConfig {
                poll_completion_capacity: capacity,
                ..ShardingConfig::default()
            };
            assert!(config.validate().is_ok(), "rejected capacity {capacity}");
        }
    }

    #[test]
    fn given_legacy_inbox_settings_when_deserialized_should_default_poll_completion_capacity() {
        let sharding: ShardingConfig = Figment::new()
            .merge(Toml::string(
                "inbox_capacity = 7\nreply_inbox_capacity = 11",
            ))
            .extract()
            .expect("existing inbox settings remain valid without the new field");

        assert_eq!(sharding.inbox_capacity, 7);
        assert_eq!(sharding.reply_inbox_capacity, 11);
        assert_eq!(sharding.poll_completion_capacity, 1024);
        assert!(sharding.validate().is_ok());
    }

    #[test]
    fn given_explicit_poll_completion_capacity_when_deserialized_should_use_independent_limit() {
        let sharding: ShardingConfig = Figment::new()
            .merge(Toml::string(
                "inbox_capacity = 7\nreply_inbox_capacity = 11\npoll_completion_capacity = 17",
            ))
            .extract()
            .expect("completion capacity can be configured independently");

        assert_eq!(sharding.inbox_capacity, 7);
        assert_eq!(sharding.reply_inbox_capacity, 11);
        assert_eq!(sharding.poll_completion_capacity, 17);
        assert!(sharding.validate().is_ok());
    }

    #[test]
    fn zero_drain_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_drain_timeout: IggyDuration::new(Duration::ZERO),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn over_cap_drain_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_drain_timeout: IggyDuration::new(
                SHUTDOWN_DRAIN_TIMEOUT_MAX + Duration::from_secs(1),
            ),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn zero_poll_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_poll_interval: IggyDuration::new(Duration::ZERO),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn over_cap_poll_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_poll_interval: IggyDuration::new(
                SHUTDOWN_POLL_INTERVAL_MAX + Duration::from_secs(1),
            ),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn poll_greater_than_drain_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_drain_timeout: IggyDuration::new(Duration::from_millis(20)),
            shutdown_poll_interval: IggyDuration::new(Duration::from_millis(50)),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn over_cap_primary_handoff_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_primary_handoff_timeout: IggyDuration::new(
                SHUTDOWN_PRIMARY_HANDOFF_TIMEOUT_MAX + Duration::from_secs(1),
            ),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn zero_primary_handoff_is_accepted() {
        let cfg = ShardingConfig {
            shutdown_primary_handoff_timeout: IggyDuration::new(Duration::ZERO),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn join_shorter_than_drain_is_rejected() {
        // A join budget under the drain would abandon shards mid-drain.
        let cfg = ShardingConfig {
            shutdown_drain_timeout: IggyDuration::new(Duration::from_secs(10)),
            shutdown_join_timeout: IggyDuration::new(Duration::from_secs(5)),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn over_cap_join_is_rejected() {
        let cfg = ShardingConfig {
            shutdown_join_timeout: IggyDuration::new(
                SHUTDOWN_JOIN_TIMEOUT_MAX + Duration::from_secs(1),
            ),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn join_equal_to_drain_is_accepted() {
        let cfg = ShardingConfig {
            shutdown_drain_timeout: IggyDuration::new(Duration::from_secs(10)),
            shutdown_join_timeout: IggyDuration::new(Duration::from_secs(10)),
            ..ShardingConfig::default()
        };
        assert!(cfg.validate().is_ok());
    }

    // Guards the single source of truth: the sharding defaults resolve
    // from the embedded TOML, not hard-coded Rust values.
    #[test]
    fn embedded_toml_resolves_sharding_defaults() {
        let toml_str = include_str!("../../../server/config.toml");
        let config: ServerConfig = Figment::new()
            .merge(Toml::string(toml_str))
            .extract()
            .expect("embedded TOML deserializes");
        config.validate().expect("embedded config validates");

        let sharding = &config.sharding;
        assert!(sharding.pin_cores);
        assert_eq!(sharding.inbox_capacity, 65536);
        assert_eq!(sharding.reply_inbox_capacity, 1024);
        assert_eq!(sharding.poll_completion_capacity, 1024);
        assert_eq!(sharding.shutdown_drain_timeout, "10 s".parse().unwrap());
        assert_eq!(sharding.shutdown_poll_interval, "50 ms".parse().unwrap());
        assert_eq!(
            sharding.shutdown_primary_handoff_timeout,
            "15 s".parse().unwrap()
        );
        assert_eq!(sharding.shutdown_join_timeout, "30 s".parse().unwrap());
        assert_eq!(sharding.reconcile_periodic_interval, "1 s".parse().unwrap());
    }

    // Extract straight from a raw table (no embedded base layer) so the
    // struct-level `#[serde(default)]` is what fills the gaps, not the
    // provider's embedded-TOML fallback.
    #[test]
    fn partial_table_fills_missing_fields_with_frozen_defaults() {
        let sharding: ShardingConfig = Figment::new()
            .merge(Toml::string("pin_cores = false"))
            .extract()
            .expect("partial sharding table deserializes");

        assert!(!sharding.pin_cores);
        assert_eq!(sharding.inbox_capacity, 65536);
        assert_eq!(sharding.reply_inbox_capacity, 1024);
        assert_eq!(sharding.poll_completion_capacity, 1024);
        assert_eq!(sharding.shutdown_drain_timeout, "10 s".parse().unwrap());
        assert_eq!(sharding.shutdown_poll_interval, "50 ms".parse().unwrap());
        assert_eq!(
            sharding.shutdown_primary_handoff_timeout,
            "15 s".parse().unwrap()
        );
        assert_eq!(sharding.shutdown_join_timeout, "30 s".parse().unwrap());
        assert_eq!(sharding.reconcile_periodic_interval, "1 s".parse().unwrap());
    }

    #[test]
    fn empty_table_yields_all_frozen_defaults() {
        let sharding: ShardingConfig = Figment::new()
            .merge(Toml::string(""))
            .extract()
            .expect("empty sharding table deserializes");

        assert!(sharding.pin_cores);
        assert_eq!(sharding.inbox_capacity, 65536);
        assert_eq!(sharding.reply_inbox_capacity, 1024);
        assert_eq!(sharding.poll_completion_capacity, 1024);
        assert_eq!(sharding.shutdown_drain_timeout, "10 s".parse().unwrap());
        assert_eq!(sharding.shutdown_poll_interval, "50 ms".parse().unwrap());
        assert_eq!(
            sharding.shutdown_primary_handoff_timeout,
            "15 s".parse().unwrap()
        );
        assert_eq!(sharding.shutdown_join_timeout, "30 s".parse().unwrap());
        assert_eq!(sharding.reconcile_periodic_interval, "1 s".parse().unwrap());
    }
}
