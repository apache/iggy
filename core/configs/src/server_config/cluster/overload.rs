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

//! `[cluster.overload]`: when a node counts as too slow to lead partitions.

use super::super::defaults::SERVER_CONFIG;
use crate::ConfigurationError;
use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::IggyDuration;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

#[expect(
    clippy::unwrap_used,
    reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
)]
fn parse_default(value: &str) -> IggyDuration {
    value.parse().unwrap()
}

fn default_window() -> IggyDuration {
    parse_default(SERVER_CONFIG.cluster.overload.window)
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and its integers are small and non-negative"
)]
fn default_ticks_run_percent_min() -> u8 {
    SERVER_CONFIG.cluster.overload.ticks_run_percent_min as u8
}

fn default_tick_lateness_p99_max() -> IggyDuration {
    parse_default(SERVER_CONFIG.cluster.overload.tick_lateness_p_99_max)
}

fn default_entry_interval() -> IggyDuration {
    parse_default(SERVER_CONFIG.cluster.overload.entry_interval)
}

fn default_recovery_interval() -> IggyDuration {
    parse_default(SERVER_CONFIG.cluster.overload.recovery_interval)
}

fn default_recovery_tick_lateness_p99_max() -> IggyDuration {
    parse_default(
        SERVER_CONFIG
            .cluster
            .overload
            .recovery_tick_lateness_p_99_max,
    )
}

/// When a node judges itself too slow to lead partitions.
///
/// Each shard measures how late the consensus ticks of its message pump run.
/// While any shard is overloaded, the node hands off the partition primaries it
/// leads and takes none. The metadata primary stays where it is, and the HTTP
/// readiness probe does not change.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct ClusterOverloadConfig {
    /// The span each verdict covers. Zero turns the detection off.
    #[serde(default = "default_window")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub window: IggyDuration,
    /// A window is late when fewer than this percentage of the consensus
    /// ticks it holds ran in it. From 1 to 100.
    #[serde(default = "default_ticks_run_percent_min")]
    pub ticks_run_percent_min: u8,
    /// A window is also late when the 99th percentile of how late its ticks
    /// ran exceeds this. Nonzero.
    #[serde(default = "default_tick_lateness_p99_max")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub tick_lateness_p99_max: IggyDuration,
    /// A shard is overloaded once every window of this span was late, so a
    /// burst of work that ends sooner moves no primary. At least `window`, and
    /// rounded up to whole windows.
    #[serde(default = "default_entry_interval")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub entry_interval: IggyDuration,
    /// An overloaded shard recovers once every window of this span ran enough
    /// ticks with the 99th percentile of their lateness at most
    /// `recovery_tick_lateness_p99_max`. At least `window`, and rounded up to
    /// whole windows.
    #[serde(default = "default_recovery_interval")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub recovery_interval: IggyDuration,
    /// The lateness bound of a recovering shard, at most
    /// `tick_lateness_p99_max`.
    #[serde(default = "default_recovery_tick_lateness_p99_max")]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[config_env(leaf)]
    pub recovery_tick_lateness_p99_max: IggyDuration,
}

impl Default for ClusterOverloadConfig {
    fn default() -> Self {
        Self {
            window: default_window(),
            ticks_run_percent_min: default_ticks_run_percent_min(),
            tick_lateness_p99_max: default_tick_lateness_p99_max(),
            entry_interval: default_entry_interval(),
            recovery_interval: default_recovery_interval(),
            recovery_tick_lateness_p99_max: default_recovery_tick_lateness_p99_max(),
        }
    }
}

impl ClusterOverloadConfig {
    /// Checks the bounds stated on each field. A zero window skips them.
    pub(super) fn validate(&self) -> Result<(), ConfigurationError> {
        let window = self.window.get_duration();
        if window.is_zero() {
            return Ok(());
        }
        let lateness_max = self.tick_lateness_p99_max.get_duration();
        let recovery_lateness_max = self.recovery_tick_lateness_p99_max.get_duration();
        let rule = if !(1..=100).contains(&self.ticks_run_percent_min) {
            Some("ticks_run_percent_min must be between 1 and 100")
        } else if lateness_max.is_zero() {
            Some("tick_lateness_p99_max must be nonzero")
        } else if recovery_lateness_max > lateness_max {
            Some("recovery_tick_lateness_p99_max must not exceed tick_lateness_p99_max")
        } else if self.entry_interval.get_duration() < window {
            Some("entry_interval must be at least window")
        } else if self.recovery_interval.get_duration() < window {
            Some("recovery_interval must be at least window")
        } else {
            None
        };
        if let Some(rule) = rule {
            eprintln!("Invalid cluster configuration: cluster.overload.{rule}");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn millis(value: u64) -> IggyDuration {
        IggyDuration::new(Duration::from_millis(value))
    }

    #[test]
    fn given_the_shipped_defaults_when_validating_should_accept_them() {
        ClusterOverloadConfig::default()
            .validate()
            .expect("the shipped defaults validate");
    }

    #[test]
    fn given_a_bound_out_of_range_when_validating_should_refuse() {
        for broken in [
            "no ticks",
            "over 100 percent",
            "zero lateness",
            "recovery lateness above lateness",
            "entry shorter than window",
            "zero entry",
            "recovery shorter than window",
        ] {
            let mut config = ClusterOverloadConfig::default();
            match broken {
                "no ticks" => config.ticks_run_percent_min = 0,
                "over 100 percent" => config.ticks_run_percent_min = 101,
                "zero lateness" => config.tick_lateness_p99_max = millis(0),
                "recovery lateness above lateness" => {
                    config.recovery_tick_lateness_p99_max = millis(300);
                }
                "entry shorter than window" => config.entry_interval = millis(9_000),
                "zero entry" => config.entry_interval = millis(0),
                "recovery shorter than window" => config.recovery_interval = millis(9_000),
                _ => unreachable!("{broken}"),
            }
            assert!(config.validate().is_err(), "{broken}");
        }
    }

    #[test]
    fn given_an_entry_interval_that_is_no_multiple_of_the_window_when_validating_should_accept_it()
    {
        let config = ClusterOverloadConfig {
            entry_interval: millis(25_000),
            ..ClusterOverloadConfig::default()
        };

        config.validate().expect("the detector rounds it up");
    }

    #[test]
    fn given_a_zero_window_when_validating_should_skip_the_other_bounds() {
        let config = ClusterOverloadConfig {
            window: millis(0),
            ticks_run_percent_min: 0,
            tick_lateness_p99_max: millis(0),
            entry_interval: millis(0),
            recovery_interval: millis(0),
            recovery_tick_lateness_p99_max: millis(1),
        };

        config.validate().expect("detection off validates");
    }
}
