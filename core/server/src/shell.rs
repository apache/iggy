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

//! The shell vocabulary.
//!
//! The shard/metadata type aliases the dispatch layer is generic over, the
//! [`ShellBus`] bound, and the `[cluster]` timer-to-tick translation every
//! consensus group boots with. Everything here is type- and config-level;
//! construction (the shard host against a live bus) stays in
//! [`crate::boot`].

use configs::server::ServerConfig;
use consensus::{ConsensusTimers, HeartbeatSchedule, VsrConsensus};
use iggy_common::variadic;
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::replica::auth::HeartbeatTimings;
use message_bus::{ConnectionInstaller, IggyMessageBus, MessageBus};
use metadata::IggyMetadata;
use metadata::MuxStateMachine;
use metadata::change_log::ChangeLog;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::LeftRightFactory;
use metadata::stm::mux::WithFactory;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use shard::IggyShard;
use shard::overload::OverloadThresholds;
use shard::shards_table::PapayaShardsTable;
use std::cell::RefCell;
use std::rc::{Rc, Weak};
use std::time::Duration;

pub(crate) type ServerMuxStateMachine = MuxStateMachine<variadic!(Users, Streams)>;

/// Cross-thread bundle carrying one `ReadHandleFactory` per metadata
/// state and one for the change log. Shard 0 mints one after `recover()`
/// and broadcasts a clone to every peer shard. Each peer rebuilds a
/// reader-mode [`ServerMuxStateMachine`] and change log on its own runtime,
/// skipping the WAL.
#[derive(Clone, Debug)]
pub(crate) struct ServerMetadataBundle {
    pub(crate) states: <variadic!(Users, Streams) as WithFactory>::Bundle,
    pub(crate) change_log: LeftRightFactory<ChangeLog>,
}

pub(crate) type ServerMetadata = IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    IggySnapshot,
    ServerMuxStateMachine,
>;

/// The shard type the dispatch layer is generic over.
///
/// `B`/`MJ`/`S`/`SB` are free; the metadata state machine (`M`) and shards
/// table (`T`) are pinned, being identical in production and the simulator.
/// Production instantiates it as [`ServerShard`], defaulting `SB` to the
/// on-disk [`PingPongSuperblock`]; the simulator supplies its own
/// `B`/`MJ`/`S`/`SB`.
pub type ShellShard<B, MJ, S, SB = PingPongSuperblock> =
    IggyShard<B, MJ, S, ServerMuxStateMachine, PapayaShardsTable, SB>;

/// Late-bound self-reference the shard host's handlers upgrade per frame.
///
/// Weak, not a strong `Rc`: the shard owns the host, so a strong reference
/// here would close the shard -> host -> shard cycle and keep the shard
/// alive past shutdown.
pub type ShellShardHandle<B, MJ, S, SB = PingPongSuperblock> =
    Rc<RefCell<Option<Weak<ShellShard<B, MJ, S, SB>>>>>;

/// Bus bounds the dispatch/pump path needs (matches `run_message_pump`).
/// Blanket-impl'd, so it is only shorthand for the four underlying bounds.
pub trait ShellBus: MessageBus + ConnectionInstaller + Clone + 'static {}
impl<B: MessageBus + ConnectionInstaller + Clone + 'static> ShellBus for B {}

/// The shard of a running server: [`ShellShard`] over the production message
/// bus, the on-disk prepare journal and snapshot, and the default superblock.
pub type ServerShard = ShellShard<Rc<IggyMessageBus>, PrepareJournal, IggySnapshot>;

/// Convert a consensus-timer interval to whole ticks, floored at one tick so a
/// sub-tick value still fires and saturated on overflow.
fn duration_to_ticks(interval: Duration) -> u64 {
    let ticks = interval.as_millis() / shard::CONSENSUS_TICK_INTERVAL.as_millis();
    u64::try_from(ticks.max(1)).unwrap_or(u64::MAX)
}

// The config checks the heartbeat values against this tick.
const _: () = assert!(
    configs::cluster::CONSENSUS_TICK.as_nanos() == shard::CONSENSUS_TICK_INTERVAL.as_nanos()
);

// The config caps the heartbeat timeouts at what `heartbeat_timings` encodes,
// so no value saturates and two different schedules never look equal.
const _: () =
    assert!(configs::cluster::MAX_CLUSTER_HEARTBEAT_TIMEOUT.as_millis() == u32::MAX as u128);

/// The five `[cluster] commit_*heartbeat*` values in consensus ticks. Every
/// consensus group uses the same schedule, because a primary that stops is a
/// host failure and not a failure of one plane.
pub(crate) fn heartbeat_schedule(config: &ServerConfig) -> HeartbeatSchedule {
    let cluster = &config.cluster;
    HeartbeatSchedule {
        grid_ticks: duration_to_ticks(cluster.commit_heartbeat_grid.get_duration()),
        busy_interval_ticks: duration_to_ticks(
            cluster.commit_busy_heartbeat_interval.get_duration(),
        ),
        busy_timeout_ticks: duration_to_ticks(cluster.commit_busy_heartbeat_timeout.get_duration()),
        idle_interval_ticks: duration_to_ticks(
            cluster.commit_idle_heartbeat_interval.get_duration(),
        ),
        idle_timeout_ticks: duration_to_ticks(cluster.commit_idle_heartbeat_timeout.get_duration()),
    }
}

/// The five heartbeat values in milliseconds. Each replica sends them in its
/// handshake, and a peer with other values refuses the link.
pub(crate) fn heartbeat_timings(config: &ServerConfig) -> HeartbeatTimings {
    let cluster = &config.cluster;
    let millis = |interval: Duration| u32::try_from(interval.as_millis()).unwrap_or(u32::MAX);
    HeartbeatTimings {
        grid_ms: millis(cluster.commit_heartbeat_grid.get_duration()),
        busy_interval_ms: millis(cluster.commit_busy_heartbeat_interval.get_duration()),
        busy_timeout_ms: millis(cluster.commit_busy_heartbeat_timeout.get_duration()),
        idle_interval_ms: millis(cluster.commit_idle_heartbeat_interval.get_duration()),
        idle_timeout_ms: millis(cluster.commit_idle_heartbeat_timeout.get_duration()),
    }
}

/// `[cluster] prepare_retransmit_interval` in consensus ticks: how often the
/// primary retransmits un-acked prepares. Applied to every consensus group,
/// matching `heartbeat_schedule`.
pub(crate) fn prepare_retransmit_ticks(config: &ServerConfig) -> u64 {
    duration_to_ticks(config.cluster.prepare_retransmit_interval.get_duration())
}

/// `[cluster] view_change_retransmit_interval` in consensus ticks: how often a
/// replica retransmits its `StartViewChange` / `DoViewChange` during a view
/// change. Applied to every consensus group, matching `heartbeat_schedule`.
pub(crate) fn view_change_retransmit_ticks(config: &ServerConfig) -> u64 {
    duration_to_ticks(
        config
            .cluster
            .view_change_retransmit_interval
            .get_duration(),
    )
}

/// `[cluster] view_change_status_timeout` in consensus ticks: the stalled
/// view-change backstop before escalating to a fresh election. Applied to every
/// consensus group, matching `heartbeat_schedule`.
pub(crate) fn view_change_status_ticks(config: &ServerConfig) -> u64 {
    duration_to_ticks(config.cluster.view_change_status_timeout.get_duration())
}

/// `[cluster] request_start_view_retransmit_interval` in consensus ticks: how
/// often a recovering or view-change backup re-requests the current `StartView`.
/// Applied to every consensus group, matching `heartbeat_schedule`.
pub(crate) fn request_start_view_ticks(config: &ServerConfig) -> u64 {
    duration_to_ticks(
        config
            .cluster
            .request_start_view_retransmit_interval
            .get_duration(),
    )
}

/// The full `[cluster]` timer set every consensus group boots with, built
/// once so the planes cannot diverge in what they apply.
pub(crate) fn consensus_timers(config: &ServerConfig) -> ConsensusTimers {
    ConsensusTimers {
        heartbeat: heartbeat_schedule(config),
        prepare_ticks: prepare_retransmit_ticks(config),
        view_change_retransmit_ticks: view_change_retransmit_ticks(config),
        view_change_status_ticks: view_change_status_ticks(config),
        request_start_view_ticks: request_start_view_ticks(config),
        probe_attempts_max: config.cluster.view_probe_attempts_max,
    }
}

/// `[cluster] repair_retry_interval` in consensus ticks: how long a stalled
/// journal-repair stream waits before re-requesting its window. Both planes'
/// repair loops share it, so it is applied once per shard (not per consensus
/// group). Clamped to `u32`, the width of the session idle-tick counter.
pub(crate) fn repair_retry_ticks(config: &ServerConfig) -> u32 {
    u32::try_from(duration_to_ticks(
        config.cluster.repair_retry_interval.get_duration(),
    ))
    .unwrap_or(u32::MAX)
}

/// `[cluster.overload]`: when a shard counts as too slow for the node to lead
/// partitions.
pub(crate) const fn overload_thresholds(config: &ServerConfig) -> OverloadThresholds {
    let overload = &config.cluster.overload;
    OverloadThresholds {
        window: overload.window.get_duration(),
        ticks_run_percent_min: overload.ticks_run_percent_min,
        tick_lateness_p99_max: overload.tick_lateness_p99_max.get_duration(),
        entry_interval: overload.entry_interval.get_duration(),
        recovery_interval: overload.recovery_interval.get_duration(),
        recovery_tick_lateness_p99_max: overload.recovery_tick_lateness_p99_max.get_duration(),
    }
}

/// `[cluster] repair_gap_debounce_interval` in consensus ticks: how long a
/// backup holds a hole before the tick opens a repair session for it, on either
/// plane. Deliberately NOT the retry interval above: that one paces an open
/// stream, and pairing them means quieting retry chatter also widens how long a
/// replication hole stays open. The shard applies
/// [`shard::REPAIR_GAP_DEBOUNCE_TICKS_MIN`] as a floor on top.
pub(crate) fn repair_gap_debounce_ticks(config: &ServerConfig) -> u32 {
    u32::try_from(duration_to_ticks(
        config.cluster.repair_gap_debounce_interval.get_duration(),
    ))
    .unwrap_or(u32::MAX)
}
