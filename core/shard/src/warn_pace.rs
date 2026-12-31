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

/// Shard ticks between two lines of one paced warning: ten seconds of
/// [`CONSENSUS_TICK_INTERVAL`](crate::CONSENSUS_TICK_INTERVAL) ticks.
const WARN_PACE_TICKS: u64 = 1_000;

/// Rate limit for one recurring warning: at most one line per
/// [`WARN_PACE_TICKS`]. Paced by shard ticks rather than wall-clock time, so a
/// simulator replay logs the same lines.
#[derive(Clone, Copy, Debug, Default)]
pub struct WarnPace {
    pub logged_at: Option<u64>,
}

impl WarnPace {
    /// Whether a line may print at `tick`. Admitting one starts the next quiet
    /// window.
    pub fn admit(&mut self, tick: u64) -> bool {
        if self
            .logged_at
            .is_some_and(|logged_at| tick.saturating_sub(logged_at) < WARN_PACE_TICKS)
        {
            return false;
        }
        self.logged_at = Some(tick);
        true
    }
}

#[cfg(test)]
mod tests;
