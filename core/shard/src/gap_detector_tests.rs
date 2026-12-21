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

//! The level-triggered repair arm the partition and metadata tick drivers
//! share.
//!
//! Its whole reason to exist is that the edge-triggered arming sites are
//! starvable, so the guards it shares with them and the debounce that keeps
//! it off healthy traffic are the parts worth pinning. Probes are built
//! here by hand: what the two planes read off their own state is
//! `partition_gap_probe`'s and `metadata_gap_probe`'s business, and the
//! simulator's driver suites cover those end to end.

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use super::{
    GapArm, GapProbe, REPAIR_GAP_DEBOUNCE_TICKS_MIN, drive_group_gap_debounce,
    group_is_gap_stopped, group_is_walk_stalled,
};
use crate::ticks::delivers_in_order;

const DEBOUNCE: u32 = 100;

/// A gap-stopped follower: committed through op 10, walkable only to 5,
/// because op 6 is not in its journal.
const fn gap_stopped() -> GapProbe {
    GapProbe {
        normal: true,
        transferring: false,
        recovery_owned: false,
        commit_min: 5,
        commit_max: 10,
        next_op_resident: false,
        missing_suffix: false,
    }
}

/// A walk-stalled follower: the same lag, but op 6 IS in its journal, so
/// nothing needs fetching and the walk just has to run.
fn walk_stalled() -> GapProbe {
    GapProbe {
        next_op_resident: true,
        ..gap_stopped()
    }
}

/// A follower level with its commit frontier that holds adopted suffix
/// headers whose bodies never arrived.
fn missing_suffix() -> GapProbe {
    GapProbe {
        commit_min: 10,
        missing_suffix: true,
        ..gap_stopped()
    }
}

#[test]
fn given_a_lagging_follower_with_the_next_op_resident_when_probed_should_not_be_gap_stopped() {
    // The half that keeps the predicate honest. A follower advances
    // commit_max from every prepare header in preflight, so commit_min <
    // commit_max is transiently true on any pipelined tick; without the
    // journal-hole test the driver would request repair against ordinary
    // produce, on every partition, forever.
    assert!(!group_is_gap_stopped(&walk_stalled()));
    assert!(group_is_gap_stopped(&gap_stopped()));
}

#[test]
fn given_a_caught_up_follower_when_probed_should_not_be_gap_stopped() {
    let caught_up = GapProbe {
        commit_min: 10,
        ..gap_stopped()
    };
    assert!(!group_is_gap_stopped(&caught_up));
}

#[test]
fn given_adopted_suffix_headers_without_bodies_when_probed_should_be_gap_stopped() {
    // The shape a commit-frontier test alone misses: both marks sit below
    // the head, so there is no lag to see, and the only other site that
    // notices is the single `on_start_view` edge that adopted the headers.
    // Left out, that class hangs until an unrelated view change.
    assert!(group_is_gap_stopped(&missing_suffix()));
    assert!(
        !group_is_gap_stopped(&GapProbe {
            missing_suffix: false,
            ..missing_suffix()
        }),
        "a caught-up replica with a complete suffix has nothing to repair"
    );
}

#[test]
fn given_a_replica_outside_normal_status_when_probed_should_not_be_gap_stopped() {
    // A view change owns the log while it runs, and `maybe_request_partition_repair`
    // refuses outside Normal anyway; arming here would only burn a nonce.
    for probe in [gap_stopped(), missing_suffix()] {
        assert!(!group_is_gap_stopped(&GapProbe {
            normal: false,
            ..probe
        }));
        assert!(!group_is_gap_stopped(&GapProbe {
            transferring: true,
            ..probe
        }));
    }
}

#[test]
fn given_recovery_already_owned_when_probed_should_not_be_gap_stopped() {
    // A session, a transfer, or a scheduled transfer re-arm all own the
    // recovery; a second one would race it or defeat the re-arm's backoff.
    for probe in [gap_stopped(), missing_suffix()] {
        assert!(!group_is_gap_stopped(&GapProbe {
            recovery_owned: true,
            ..probe
        }));
    }
}

#[test]
fn given_a_gap_stopped_follower_when_debouncing_should_arm_only_at_the_threshold() {
    let probe = gap_stopped();
    let mut gap_ticks = 0;
    for tick in 1..DEBOUNCE {
        assert_eq!(
            drive_group_gap_debounce(&probe, &mut gap_ticks, DEBOUNCE, true),
            GapArm::NotDue,
            "armed at tick {tick}, before the debounce elapsed"
        );
    }
    assert_eq!(
        drive_group_gap_debounce(&probe, &mut gap_ticks, DEBOUNCE, true),
        GapArm::Arm
    );
}

#[test]
fn given_a_debounce_in_progress_when_the_gap_closes_should_reset_the_counter() {
    let stopped = gap_stopped();
    let walkable = GapProbe {
        next_op_resident: true,
        ..stopped
    };
    let mut gap_ticks = 0;
    for _ in 0..DEBOUNCE - 1 {
        drive_group_gap_debounce(&stopped, &mut gap_ticks, DEBOUNCE, true);
    }
    assert_eq!(gap_ticks, DEBOUNCE - 1);

    assert_eq!(
        drive_group_gap_debounce(&walkable, &mut gap_ticks, DEBOUNCE, true),
        GapArm::NotDue
    );
    assert_eq!(gap_ticks, 0, "progress must restart the debounce");
    assert_eq!(
        drive_group_gap_debounce(&stopped, &mut gap_ticks, DEBOUNCE, true),
        GapArm::NotDue,
        "a fresh gap must serve its own debounce, not inherit the old count"
    );
}

#[test]
fn given_a_follower_with_resident_committed_ops_when_probed_should_be_walk_stalled() {
    assert!(group_is_walk_stalled(&walk_stalled()));
    assert!(
        !group_is_walk_stalled(&gap_stopped()),
        "a missing next op is repair's job; a walk over it would stop dead"
    );
}

#[test]
fn given_a_caught_up_follower_when_probed_should_not_be_walk_stalled() {
    let caught_up = GapProbe {
        commit_min: 10,
        ..walk_stalled()
    };
    assert!(!group_is_walk_stalled(&caught_up));
}

#[test]
fn given_a_replica_outside_normal_status_when_probed_should_not_be_walk_stalled() {
    let electing = GapProbe {
        normal: false,
        ..walk_stalled()
    };
    assert!(!group_is_walk_stalled(&electing));

    // Same gate as the on-commit arm: a walk during a transfer can advance
    // commit_min past the incoming frontier.
    let installing = GapProbe {
        transferring: true,
        ..walk_stalled()
    };
    assert!(!group_is_walk_stalled(&installing));
}

#[test]
fn given_recovery_already_owned_when_the_next_op_is_resident_should_still_be_walk_stalled() {
    // Deliberate: `apply_repaired_prepare` journals without walking, so a
    // gated walk would sit parked for the whole session while the resident
    // prefix is already applicable.
    assert!(group_is_walk_stalled(&GapProbe {
        recovery_owned: true,
        ..walk_stalled()
    }));
}

#[test]
fn given_any_probe_when_evaluated_should_never_be_both_gap_stopped_and_walk_stalled() {
    // If they ever overlap, one tick both arms repair and walks the window
    // it is fetching, and the arm refetches a resident committed prefix.
    for normal in [false, true] {
        for transferring in [false, true] {
            for recovery_owned in [false, true] {
                for (commit_min, commit_max) in [(5, 10), (10, 10)] {
                    for next_op_resident in [false, true] {
                        for missing_suffix in [false, true] {
                            let probe = GapProbe {
                                normal,
                                transferring,
                                recovery_owned,
                                commit_min,
                                commit_max,
                                next_op_resident,
                                missing_suffix,
                            };
                            assert!(
                                !(group_is_gap_stopped(&probe) && group_is_walk_stalled(&probe)),
                                "both predicates claim {probe:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn given_a_missing_suffix_over_a_walkable_lag_when_evaluated_should_prefer_the_walk() {
    // Arming here would request `(commit_min, head]`: the committed prefix
    // this replica already holds resident, refetched, plus the suffix. The
    // walk closes the lag first -- `commit_max` cannot move while the suffix
    // is short of quorum -- and the suffix arms on the pass after.
    let probe = GapProbe {
        missing_suffix: true,
        ..walk_stalled()
    };
    assert!(group_is_walk_stalled(&probe));
    assert!(
        !group_is_gap_stopped(&probe),
        "a walkable lag must win the tick; the suffix arm waits for it to close"
    );
    assert!(
        group_is_gap_stopped(&GapProbe {
            commit_min: probe.commit_max,
            ..probe
        }),
        "and the same replica arms once the lag is gone"
    );
}

#[test]
fn given_the_arm_budget_spent_when_debouncing_should_defer_without_losing_the_debounce() {
    let probe = gap_stopped();
    let mut gap_ticks = DEBOUNCE;
    assert_eq!(
        drive_group_gap_debounce(&probe, &mut gap_ticks, DEBOUNCE, false),
        GapArm::Deferred,
        "a spent budget must refuse the arm"
    );
    assert!(
        gap_ticks > DEBOUNCE,
        "a refused group stays due; restarting its debounce would push the \
         arm a whole interval out per contended tick"
    );
    assert_eq!(
        drive_group_gap_debounce(&probe, &mut gap_ticks, DEBOUNCE, true),
        GapArm::Arm,
        "the same group arms on the next pass with a slot free"
    );
}

#[test]
fn given_a_debounce_shorter_than_the_floor_when_driven_should_hold_until_the_floor() {
    // `repair_retry_interval` is an operator knob whose primary meaning is
    // the stalled-stream retry, and `duration_to_ticks` floors it at one
    // tick. One tick of lag is ordinary pipelining, so without a floor of
    // its own a shortened retry interval would arm repair against a single
    // reordered prepare.
    let probe = gap_stopped();
    let mut gap_ticks = 0;
    for tick in 1..REPAIR_GAP_DEBOUNCE_TICKS_MIN {
        assert_eq!(
            drive_group_gap_debounce(&probe, &mut gap_ticks, 1, true),
            GapArm::NotDue,
            "a 1-tick debounce armed at tick {tick}, under the floor"
        );
    }
    assert_eq!(
        drive_group_gap_debounce(&probe, &mut gap_ticks, 1, true),
        GapArm::Arm
    );
}

#[test]
fn given_a_gap_stopped_group_when_the_journal_head_grows_in_order_should_restart_the_debounce() {
    assert!(delivers_in_order(Some(4), Some(5), 5));
    assert!(
        !delivers_in_order(Some(5), Some(5), 5),
        "a stopped head lets the debounce run out"
    );
    assert!(
        !delivers_in_order(Some(5), Some(8), 5),
        "a hole below the head needs repair"
    );
    assert!(!delivers_in_order(None, Some(5), 5));
    assert!(!delivers_in_order(Some(5), None, 5));
}
