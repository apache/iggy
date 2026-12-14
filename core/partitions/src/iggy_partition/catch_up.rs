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

use std::cell::Cell;
use std::time::{Duration, Instant};

/// A replica that trails its commit point for longer than this keeps up too
/// badly to take the primary of the partition.
pub const CATCH_UP_TRAIL_MAX: Duration = Duration::from_millis(500);

/// Whether a replica of a partition kept up with its commit point lately. A
/// replica that is caught up at the instant a move probes it can still be one
/// that trails for seconds between probes.
#[derive(Debug, Default)]
pub struct CatchUp {
    trailing_since: Cell<Option<Instant>>,
    /// The last time the replica trailed for longer than
    /// [`CATCH_UP_TRAIL_MAX`] or repaired its journal.
    unsteady_at: Cell<Option<Instant>>,
}

impl CatchUp {
    /// Record whether the replica trails its commit point at `now`, and
    /// whether a journal repair runs.
    pub fn observe(&self, now: Instant, trailing: bool, repairing: bool) {
        let trailing_since = trailing.then(|| self.trailing_since.get().unwrap_or(now));
        self.trailing_since.set(trailing_since);
        let trailed_long =
            trailing_since.is_some_and(|since| now.duration_since(since) > CATCH_UP_TRAIL_MAX);
        if trailed_long || repairing {
            self.unsteady_at.set(Some(now));
        }
    }

    /// Whether the replica kept up for `interval` up to `now`.
    #[must_use]
    pub fn steady_for(&self, now: Instant, interval: Duration) -> bool {
        self.trailing_since
            .get()
            .is_none_or(|since| now.duration_since(since) <= CATCH_UP_TRAIL_MAX)
            && self
                .unsteady_at
                .get()
                .is_none_or(|at| now.duration_since(at) >= interval)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(5);

    #[test]
    fn given_a_replica_that_never_trailed_should_be_steady() {
        let catch_up = CatchUp::default();
        let now = Instant::now();

        catch_up.observe(now, false, false);

        assert!(catch_up.steady_for(now, INTERVAL));
    }

    #[test]
    fn given_short_trails_when_commits_arrive_should_stay_steady() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        for step in 0..100_u32 {
            let now = start + Duration::from_millis(u64::from(step) * 100);
            catch_up.observe(now, step % 2 == 0, false);
        }

        assert!(catch_up.steady_for(start + Duration::from_secs(10), INTERVAL));
    }

    #[test]
    fn given_a_trail_longer_than_the_maximum_should_be_unsteady_for_the_interval() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        catch_up.observe(start, true, false);
        let caught_up_at = start + CATCH_UP_TRAIL_MAX + Duration::from_millis(1);
        catch_up.observe(caught_up_at, true, false);
        catch_up.observe(caught_up_at, false, false);

        assert!(!catch_up.steady_for(caught_up_at + INTERVAL / 2, INTERVAL));
        assert!(catch_up.steady_for(caught_up_at + INTERVAL, INTERVAL));
    }

    #[test]
    fn given_a_trail_in_progress_past_the_maximum_should_be_unsteady_before_it_is_observed_again() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        catch_up.observe(start, true, false);

        assert!(catch_up.steady_for(start + CATCH_UP_TRAIL_MAX, INTERVAL));
        assert!(!catch_up.steady_for(start + INTERVAL * 3, INTERVAL));
    }

    #[test]
    fn given_a_journal_repair_should_be_unsteady_for_the_interval_after_it() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        catch_up.observe(start, false, true);
        let repaired_at = start + Duration::from_secs(1);
        catch_up.observe(repaired_at, false, true);
        catch_up.observe(repaired_at, false, false);

        assert!(!catch_up.steady_for(repaired_at + INTERVAL / 2, INTERVAL));
        assert!(catch_up.steady_for(repaired_at + INTERVAL, INTERVAL));
    }
}
