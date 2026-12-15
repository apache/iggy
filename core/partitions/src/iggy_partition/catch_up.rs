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

/// A replica that applies no commit for longer than this sees no traffic. A
/// steady window without traffic says nothing about how the replica copes
/// under load.
pub const CATCH_UP_TRAFFIC_GAP_MAX: Duration = Duration::from_secs(1);

/// Whether a replica of a partition kept up with its commit point lately. A
/// replica that is caught up at the instant a move probes it can still be one
/// that trails for seconds between probes.
#[derive(Debug, Default)]
pub struct CatchUp {
    trailing_since: Cell<Option<Instant>>,
    /// The last time the replica trailed for longer than
    /// [`CATCH_UP_TRAIL_MAX`] or repaired its journal.
    unsteady_at: Cell<Option<Instant>>,
    /// The commit point at the last observation.
    commit_min: Cell<Option<u64>>,
    /// When the replica last applied a commit.
    applied_at: Cell<Option<Instant>>,
    /// When the current run of commits began, none of them more than
    /// [`CATCH_UP_TRAFFIC_GAP_MAX`] after the one before.
    traffic_since: Cell<Option<Instant>>,
}

impl CatchUp {
    /// Record how far the replica applied and knows committed at `now`, and
    /// whether a journal repair runs.
    pub fn observe(&self, now: Instant, commit_min: u64, commit_max: u64, repairing: bool) {
        let trailing = commit_min < commit_max;
        // A trail that ended since the last observation still counts.
        let trail_start = self
            .trailing_since
            .get()
            .or_else(|| trailing.then_some(now));
        self.trailing_since.set(trail_start.filter(|_| trailing));
        let trailed_long =
            trail_start.is_some_and(|since| now.duration_since(since) > CATCH_UP_TRAIL_MAX);
        if trailed_long || repairing {
            self.unsteady_at.set(Some(now));
        }
        let Some(previous) = self.commit_min.replace(Some(commit_min)) else {
            return;
        };
        if commit_min < previous {
            self.applied_at.set(None);
            self.traffic_since.set(None);
        } else if commit_min > previous {
            let quiet = self
                .applied_at
                .get()
                .is_none_or(|at| now.duration_since(at) > CATCH_UP_TRAFFIC_GAP_MAX);
            if quiet {
                self.traffic_since.set(Some(now));
            }
            self.applied_at.set(Some(now));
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

    /// Whether the replica applied commits throughout the `interval` up to
    /// `now`, with no gap longer than [`CATCH_UP_TRAFFIC_GAP_MAX`]. Together
    /// with [`Self::steady_for`] over the same interval, it proves that the
    /// replica kept up while traffic flowed.
    #[must_use]
    pub fn under_traffic_for(&self, now: Instant, interval: Duration) -> bool {
        self.applied_at
            .get()
            .is_some_and(|at| now.duration_since(at) <= CATCH_UP_TRAFFIC_GAP_MAX)
            && self
                .traffic_since
                .get()
                .is_some_and(|since| now.duration_since(since) >= interval)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(5);
    const COMMITTED: u64 = 10;

    /// Observe a replica at `now` that trails its commit point or not, with no
    /// commit applied since the last observation.
    fn observe_trailing(catch_up: &CatchUp, now: Instant, trailing: bool, repairing: bool) {
        catch_up.observe(now, COMMITTED, COMMITTED + u64::from(trailing), repairing);
    }

    /// Apply one commit every `step` from `start`, the first at `first`, for
    /// `steps` steps after the first, caught up at each. Returns the time and
    /// the commit point of the last observation.
    fn apply_every(
        catch_up: &CatchUp,
        start: Instant,
        first: u64,
        step: Duration,
        steps: u32,
    ) -> (Instant, u64) {
        let mut last = (start, first);
        for applied in 0..=steps {
            last = (start + step * applied, first + u64::from(applied));
            catch_up.observe(last.0, last.1, last.1, false);
        }
        last
    }

    #[test]
    fn given_a_replica_that_never_trailed_should_be_steady() {
        let catch_up = CatchUp::default();
        let now = Instant::now();

        observe_trailing(&catch_up, now, false, false);

        assert!(catch_up.steady_for(now, INTERVAL));
    }

    #[test]
    fn given_short_trails_when_commits_arrive_should_stay_steady() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        for step in 0..100_u32 {
            let now = start + Duration::from_millis(u64::from(step) * 100);
            observe_trailing(&catch_up, now, step % 2 == 0, false);
        }

        assert!(catch_up.steady_for(start + Duration::from_secs(10), INTERVAL));
    }

    #[test]
    fn given_a_trail_longer_than_the_maximum_should_be_unsteady_for_the_interval() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, true, false);
        let caught_up_at = start + CATCH_UP_TRAIL_MAX + Duration::from_millis(1);
        observe_trailing(&catch_up, caught_up_at, true, false);
        observe_trailing(&catch_up, caught_up_at, false, false);

        assert!(!catch_up.steady_for(caught_up_at + INTERVAL / 2, INTERVAL));
        assert!(catch_up.steady_for(caught_up_at + INTERVAL, INTERVAL));
    }

    #[test]
    fn given_a_trail_past_the_maximum_when_first_observed_caught_up_should_be_unsteady_for_the_interval()
     {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, true, false);
        let caught_up_at = start + CATCH_UP_TRAIL_MAX + Duration::from_millis(1);

        observe_trailing(&catch_up, caught_up_at, false, false);

        assert!(!catch_up.steady_for(caught_up_at, INTERVAL));
        assert!(!catch_up.steady_for(caught_up_at + INTERVAL / 2, INTERVAL));
        assert!(catch_up.steady_for(caught_up_at + INTERVAL, INTERVAL));
    }

    #[test]
    fn given_a_trail_within_the_maximum_when_caught_up_should_stay_steady() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, true, false);
        let caught_up_at = start + CATCH_UP_TRAIL_MAX;

        observe_trailing(&catch_up, caught_up_at, false, false);

        assert!(catch_up.steady_for(caught_up_at, INTERVAL));
    }

    #[test]
    fn given_a_trail_in_progress_past_the_maximum_should_be_unsteady_before_it_is_observed_again() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, true, false);

        assert!(catch_up.steady_for(start + CATCH_UP_TRAIL_MAX, INTERVAL));
        assert!(!catch_up.steady_for(start + INTERVAL * 3, INTERVAL));
    }

    #[test]
    fn given_a_journal_repair_should_be_unsteady_for_the_interval_after_it() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, false, true);
        let repaired_at = start + Duration::from_secs(1);
        observe_trailing(&catch_up, repaired_at, false, true);
        observe_trailing(&catch_up, repaired_at, false, false);

        assert!(!catch_up.steady_for(repaired_at + INTERVAL / 2, INTERVAL));
        assert!(catch_up.steady_for(repaired_at + INTERVAL, INTERVAL));
    }

    #[test]
    fn given_an_idle_replica_when_steady_for_the_interval_should_not_count_as_under_traffic() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        observe_trailing(&catch_up, start, false, false);
        let later = start + INTERVAL * 2;
        observe_trailing(&catch_up, later, false, false);

        assert!(catch_up.steady_for(later, INTERVAL));
        assert!(!catch_up.under_traffic_for(later, INTERVAL));
    }

    #[test]
    fn given_commits_throughout_the_interval_should_count_as_under_traffic() {
        let catch_up = CatchUp::default();
        let start = Instant::now();

        let (last, _) = apply_every(&catch_up, start, COMMITTED, Duration::from_millis(100), 60);

        assert!(catch_up.under_traffic_for(last, INTERVAL));
        assert!(catch_up.steady_for(last, INTERVAL));
    }

    #[test]
    fn given_commits_further_apart_than_the_gap_maximum_should_not_count_as_under_traffic() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        let step = CATCH_UP_TRAFFIC_GAP_MAX + Duration::from_millis(1);

        let (last, _) = apply_every(&catch_up, start, COMMITTED, step, 10);

        assert!(!catch_up.under_traffic_for(last, INTERVAL));
    }

    #[test]
    fn given_traffic_that_stopped_when_the_gap_maximum_passed_should_not_count_as_under_traffic() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        let (last, _) = apply_every(&catch_up, start, COMMITTED, Duration::from_millis(100), 60);

        let quiet = last + CATCH_UP_TRAFFIC_GAP_MAX + Duration::from_millis(1);

        assert!(!catch_up.under_traffic_for(quiet, INTERVAL));
    }

    #[test]
    fn given_a_quiet_gap_when_traffic_resumes_should_count_the_interval_from_the_resumption() {
        let catch_up = CatchUp::default();
        let start = Instant::now();
        let step = Duration::from_millis(100);
        let (last, commit) = apply_every(&catch_up, start, COMMITTED, step, 60);
        let resumed = last + CATCH_UP_TRAFFIC_GAP_MAX * 2;

        let (short, commit) = apply_every(&catch_up, resumed, commit + 1, step, 10);
        assert!(!catch_up.under_traffic_for(short, INTERVAL));
        let (long, _) = apply_every(&catch_up, short + step, commit + 1, step, 40);
        assert!(catch_up.under_traffic_for(long, INTERVAL));
    }
}
