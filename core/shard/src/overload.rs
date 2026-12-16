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

//! Whether the message pump of a shard runs its consensus ticks too late for
//! the node to lead partitions.
//!
//! A primary on a starved node keeps its heartbeats just inside the timeout,
//! so its backups never depose it, while every request it leads waits for the
//! pump. The verdict of each shard lands in its [`ShardPlacement`], and while
//! any shard of the node is overloaded, the node hands off the partition
//! primaries it leads and takes none.
//!
//! [`ShardPlacement`]: crate::coordinator::ShardPlacement

use crate::{CONSENSUS_TICK_INTERVAL, IggyShard};
use consensus::MetadataHandle;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::{Cell, RefCell};
use std::mem;
use std::time::Duration;

/// When an `OverloadDetector` enters and leaves the overloaded state,
/// `[cluster.overload]` of the server config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverloadThresholds {
    /// The span of each verdict. Zero turns the detection off.
    pub window: Duration,
    /// A window is late when fewer of the ticks it holds ran.
    pub ticks_run_percent_min: u8,
    /// A window is also late when the 99th percentile of its tick lateness is
    /// above this.
    pub tick_lateness_p99_max: Duration,
    /// How long every window has to be late before the shard is overloaded, so
    /// that a burst of work moves no primary. Rounded up to whole windows.
    pub entry_interval: Duration,
    /// How long every window has to stay calm before the shard recovers. Rounded
    /// up to whole windows.
    pub recovery_interval: Duration,
    /// The lateness bound of a calm window.
    pub recovery_tick_lateness_p99_max: Duration,
}

impl OverloadThresholds {
    /// The values `core/server/config.toml` ships.
    pub const DEFAULT: Self = Self {
        window: Duration::from_secs(10),
        ticks_run_percent_min: 70,
        tick_lateness_p99_max: Duration::from_millis(250),
        entry_interval: Duration::from_secs(30),
        recovery_interval: Duration::from_secs(60),
        recovery_tick_lateness_p99_max: Duration::from_millis(10),
    };
}

impl Default for OverloadThresholds {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// The ticks of one closed window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TickWindow {
    /// Ticks that ran, against the ticks the window holds.
    pub(crate) ticks_run_percent: u64,
    pub(crate) tick_lateness_p99: Duration,
}

/// A change of verdict, with the window that caused it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverloadTransition {
    Entered(TickWindow),
    Recovered(TickWindow),
}

/// The verdict of one shard, judged once per window from the ticks of its
/// pump.
#[derive(Debug, Default)]
pub(crate) struct OverloadDetector {
    /// When the open window began, on the bus clock in microseconds.
    window_start: Option<u64>,
    /// How late each tick of the open window ran, in microseconds.
    lateness_micros: Vec<u32>,
    /// The CPU time of password checks in the open window, and the part of it
    /// since the last tick.
    password_checks: Duration,
    password_checks_since_tick: Duration,
    overloaded: bool,
    /// The start of the first window of the run that may change the verdict:
    /// late windows while the shard is healthy, calm ones while it is
    /// overloaded.
    run_since: Option<u64>,
}

impl OverloadDetector {
    #[must_use]
    pub(crate) const fn overloaded(&self) -> bool {
        self.overloaded
    }

    /// Count one tick that ran at `now_micros`, `lateness` after it was due,
    /// and judge the window that it closes.
    pub(crate) fn record_tick(
        &mut self,
        thresholds: &OverloadThresholds,
        now_micros: u64,
        lateness: Duration,
    ) -> Option<OverloadTransition> {
        if thresholds.window.is_zero() {
            self.pause();
            self.overloaded = false;
            return None;
        }
        let checks_since_tick = mem::take(&mut self.password_checks_since_tick);
        let Some(start) = self.window_start else {
            self.window_start = Some(now_micros);
            return None;
        };
        self.password_checks += checks_since_tick;
        let lateness = lateness.saturating_sub(checks_since_tick);
        self.lateness_micros
            .push(u32::try_from(lateness.as_micros()).unwrap_or(u32::MAX));
        let elapsed = Duration::from_micros(now_micros.saturating_sub(start));
        if elapsed < thresholds.window {
            return None;
        }
        let password_checks = mem::take(&mut self.password_checks);
        let window = self.close_window(elapsed.saturating_sub(password_checks));
        self.window_start = Some(now_micros);
        self.judge(thresholds, window, start, now_micros)
    }

    /// Leave the CPU time of a password check out of the window: a handoff of
    /// partitions does not take the clients that sign in off the node. The time
    /// that a check waits for the CPU still counts, because that is starvation.
    const fn exclude_password_check(&mut self, cpu_time: Duration) {
        self.password_checks_since_tick = self.password_checks_since_tick.saturating_add(cpu_time);
    }

    /// Drop the open window, for a time in which the pump does work that no
    /// verdict should cover, such as storage recovery at boot. The verdict
    /// stays.
    pub(crate) fn pause(&mut self) {
        self.window_start = None;
        self.lateness_micros.clear();
        self.password_checks = Duration::ZERO;
        self.password_checks_since_tick = Duration::ZERO;
        self.run_since = None;
    }

    fn close_window(&mut self, elapsed: Duration) -> TickWindow {
        let ticks = self.lateness_micros.len();
        let tick_micros = CONSENSUS_TICK_INTERVAL.as_micros();
        let ticks_run_percent = (ticks as u128 * tick_micros * 100)
            .checked_div(elapsed.as_micros())
            .map_or(100, |percent| percent.min(100));
        let p99_rank = (ticks * 99).div_ceil(100).saturating_sub(1);
        let tick_lateness_p99 = if ticks == 0 {
            elapsed
        } else {
            let (_, p99, _) = self.lateness_micros.select_nth_unstable(p99_rank);
            Duration::from_micros(u64::from(*p99))
        };
        self.lateness_micros.clear();
        TickWindow {
            ticks_run_percent: u64::try_from(ticks_run_percent).unwrap_or(u64::MAX),
            tick_lateness_p99,
        }
    }

    fn judge(
        &mut self,
        thresholds: &OverloadThresholds,
        window: TickWindow,
        start: u64,
        now_micros: u64,
    ) -> Option<OverloadTransition> {
        let enough_ticks = window.ticks_run_percent >= u64::from(thresholds.ticks_run_percent_min);
        let (against_verdict, interval) = if self.overloaded {
            let calm = enough_ticks
                && window.tick_lateness_p99 <= thresholds.recovery_tick_lateness_p99_max;
            (calm, thresholds.recovery_interval)
        } else {
            let late = !enough_ticks || window.tick_lateness_p99 > thresholds.tick_lateness_p99_max;
            (late, thresholds.entry_interval)
        };
        if !against_verdict {
            self.run_since = None;
            return None;
        }
        let run_since = *self.run_since.get_or_insert(start);
        let run = Duration::from_micros(now_micros.saturating_sub(run_since));
        // A window closes a little after its end, so a run of windows passes an
        // interval that ends inside the next one.
        let span = thresholds.window.as_nanos();
        if run.as_nanos() < interval.as_nanos().div_ceil(span) * span {
            return None;
        }
        self.run_since = None;
        self.overloaded = !self.overloaded;
        Some(if self.overloaded {
            OverloadTransition::Entered(window)
        } else {
            OverloadTransition::Recovered(window)
        })
    }
}

/// The detector of one shard with the thresholds it judges by.
#[derive(Debug, Default)]
pub(crate) struct PumpOverload {
    thresholds: Cell<OverloadThresholds>,
    detector: RefCell<OverloadDetector>,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Set the thresholds of the overload detector of this shard.
    pub fn set_overload_thresholds(&self, thresholds: OverloadThresholds) {
        self.pump_overload.thresholds.set(thresholds);
    }

    /// Tell the overload detector how much CPU time this shard spent on the
    /// password check of a client that signs in.
    pub fn note_password_check(&self, cpu_time: Duration) {
        self.pump_overload
            .detector
            .borrow_mut()
            .exclude_password_check(cpu_time);
    }

    /// Whether a shard of this node judged its pump overloaded. The node then
    /// leads no partition, see `tick_primary_shedding`.
    #[must_use]
    pub fn node_overloaded(&self) -> bool {
        self.senders
            .iter()
            .any(|sender| sender.placement().pump_overloaded.get() != 0)
    }

    /// Count one consensus tick of the pump that ran `lateness` after it was
    /// due.
    pub(crate) fn record_pump_tick(&self, lateness: Duration) {
        let mut detector = self.pump_overload.detector.borrow_mut();
        // Boot replays storage on the pump, and a node that waits for its
        // storage to be verified leads nothing anyway.
        if !self.plane.metadata().applied_frontier().storage_verified() {
            detector.pause();
            return;
        }
        let transition = detector.record_tick(
            &self.pump_overload.thresholds.get(),
            self.bus.monotonic_micros(),
            lateness,
        );
        let overloaded = detector.overloaded();
        let placement = self
            .senders
            .get(usize::from(self.id))
            .map(crate::TaggedSender::placement);
        if let Some(placement) = placement
            && (placement.pump_overloaded.get() != 0) != overloaded
        {
            let _: i64 = placement.pump_overloaded.set(i64::from(overloaded));
        }
        match transition {
            Some(OverloadTransition::Entered(window)) => tracing::warn!(
                target: "shard",
                shard = self.id,
                ticks_run_percent = window.ticks_run_percent,
                tick_lateness_p99_ms = window.tick_lateness_p99.as_millis(),
                "the message pump of this shard runs too late; the node hands off the \
                 partitions it leads and takes none until it recovers"
            ),
            Some(OverloadTransition::Recovered(window)) => tracing::info!(
                target: "shard",
                shard = self.id,
                ticks_run_percent = window.ticks_run_percent,
                tick_lateness_p99_ms = window.tick_lateness_p99.as_millis(),
                "the message pump of this shard recovered; the node may lead partitions again"
            ),
            None => {}
        }
    }
}

#[cfg(test)]
mod tests;
