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

use super::*;

const TICK_MICROS: u64 = 10_000;
const SECOND_MICROS: u64 = 1_000_000;

/// A pump that runs one tick every `period_micros`, each `lateness` late.
struct Pump {
    detector: OverloadDetector,
    thresholds: OverloadThresholds,
    now_micros: u64,
}

impl Pump {
    fn new() -> Self {
        Self {
            detector: OverloadDetector::default(),
            thresholds: OverloadThresholds::DEFAULT,
            now_micros: 0,
        }
    }

    /// Run ticks for `seconds` and return every transition they caused.
    fn run(
        &mut self,
        seconds: u64,
        period_micros: u64,
        lateness: Duration,
    ) -> Vec<OverloadTransition> {
        let end = self.now_micros + seconds * SECOND_MICROS;
        let mut transitions = Vec::new();
        while self.now_micros < end {
            transitions.extend(self.run_tick(period_micros, lateness));
        }
        transitions
    }

    fn run_tick(&mut self, period_micros: u64, lateness: Duration) -> Option<OverloadTransition> {
        self.now_micros += period_micros;
        self.detector
            .record_tick(&self.thresholds, self.now_micros, lateness)
    }

    /// Run for `seconds` with a password check before every tick, which takes
    /// `check_micros` of CPU time and waits another `starved_micros` for it.
    fn run_with_password_checks(
        &mut self,
        seconds: u64,
        check_micros: u64,
        starved_micros: u64,
    ) -> Vec<OverloadTransition> {
        let end = self.now_micros + seconds * SECOND_MICROS;
        let mut transitions = Vec::new();
        while self.now_micros < end {
            self.detector
                .exclude_password_check(Duration::from_micros(check_micros));
            transitions.extend(self.run_tick(
                TICK_MICROS + check_micros + starved_micros,
                Duration::from_micros(check_micros + starved_micros),
            ));
        }
        transitions
    }

    fn healthy(&mut self, seconds: u64) -> Vec<OverloadTransition> {
        self.run(seconds, TICK_MICROS, Duration::from_micros(200))
    }

    /// A pump that a short healthy run and a long starvation overloaded.
    fn overloaded() -> Self {
        let mut pump = Self::new();
        assert_eq!(pump.healthy(1), []);
        assert_eq!(entered(&pump.run(40, 2 * TICK_MICROS, Duration::ZERO)), 1);
        pump
    }
}

fn entered(transitions: &[OverloadTransition]) -> usize {
    transitions
        .iter()
        .filter(|transition| matches!(transition, OverloadTransition::Entered(_)))
        .count()
}

fn recovered(transitions: &[OverloadTransition]) -> usize {
    transitions
        .iter()
        .filter(|transition| matches!(transition, OverloadTransition::Recovered(_)))
        .count()
}

#[test]
fn given_ticks_on_time_when_windows_close_should_never_overload() {
    let mut pump = Pump::new();

    let transitions = pump.healthy(600);

    assert_eq!(transitions, []);
    assert!(!pump.detector.overloaded());
}

#[test]
fn given_ticks_late_by_tens_of_milliseconds_when_windows_close_should_not_overload() {
    let mut pump = Pump::new();

    let transitions = pump.run(120, 12_000, Duration::from_millis(100));

    assert_eq!(transitions, []);
}

#[test]
fn given_fewer_ticks_than_the_minimum_when_every_window_of_the_entry_interval_is_late_should_overload()
 {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(45, 2 * TICK_MICROS, Duration::from_millis(1));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
    let Some(OverloadTransition::Entered(window)) = transitions.first() else {
        panic!("{transitions:?}");
    };
    assert!(window.ticks_run_percent < 70, "{window:?}");
    assert!(pump.detector.overloaded());
}

#[test]
fn given_a_late_tail_above_the_maximum_when_every_window_of_the_entry_interval_is_late_should_overload()
 {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(35, TICK_MICROS, Duration::from_millis(300));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
    assert!(pump.detector.overloaded());
}

/// A burst of work ends by itself, so it must not count as an overload wherever
/// it falls between the windows.
#[test]
fn given_a_burst_that_leaves_one_window_of_the_entry_interval_on_time_when_it_ends_should_not_overload()
 {
    for (burst, healthy_before, lateness) in [(9, 0, 300), (9, 5, 300), (20, 0, 10), (20, 5, 10)] {
        let mut pump = Pump::new();
        assert_eq!(pump.healthy(1 + healthy_before), []);

        let mut transitions = pump.run(burst, 2 * TICK_MICROS, Duration::from_millis(lateness));
        transitions.extend(pump.healthy(60));

        assert_eq!(
            transitions,
            [],
            "{burst} s at {lateness} ms lateness, {healthy_before} s into a window"
        );
    }
}

/// Clients that sign in keep the pump busy for as long as there are some left,
/// so no interval outlasts every such burst.
#[test]
fn given_a_pump_late_only_by_password_checks_when_they_go_on_for_minutes_should_not_overload() {
    const CHECK_MICROS: u64 = 300_000;
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run_with_password_checks(180, CHECK_MICROS, 0);

    assert_eq!(transitions, []);
}

/// A starved node waits for the CPU inside its password checks too, so clients
/// that sign in without a pause must not hide it.
#[test]
fn given_a_starved_pump_that_only_checks_passwords_when_the_checks_wait_for_the_cpu_should_overload()
 {
    const CHECK_MICROS: u64 = 11_000;
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run_with_password_checks(45, CHECK_MICROS, 4 * CHECK_MICROS);

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
    let Some(OverloadTransition::Entered(window)) = transitions.first() else {
        panic!("{transitions:?}");
    };
    assert!(window.ticks_run_percent < 25, "{window:?}");
}

#[test]
fn given_late_windows_when_one_between_them_is_on_time_should_start_the_run_again() {
    let mut pump = Pump::new();
    assert_eq!(pump.run(21, 2 * TICK_MICROS, Duration::ZERO), []);
    assert_eq!(pump.healthy(10), []);

    assert_eq!(pump.run(21, 2 * TICK_MICROS, Duration::ZERO), []);
    let transitions = pump.run(20, 2 * TICK_MICROS, Duration::ZERO);

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
}

#[test]
fn given_an_entry_interval_of_one_window_when_a_window_is_late_should_overload() {
    let mut pump = Pump::new();
    pump.thresholds.entry_interval = pump.thresholds.window;

    let transitions = pump.run(11, 2 * TICK_MICROS, Duration::ZERO);

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
}

#[test]
fn given_an_entry_interval_between_two_multiples_of_the_window_when_windows_are_late_should_wait_for_the_higher_one()
 {
    let mut pump = Pump::new();
    pump.thresholds.entry_interval = pump.thresholds.window * 5 / 2;

    assert_eq!(pump.run(29, 2 * TICK_MICROS, Duration::ZERO), []);
    let transitions = pump.run(2, 2 * TICK_MICROS, Duration::ZERO);

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
}

/// A window closes on the first tick after its end, so two windows together
/// can outlast an interval that needs a third.
#[test]
fn given_an_interval_just_above_a_multiple_of_the_window_when_windows_close_late_should_wait_for_the_next_one()
 {
    const PERIOD_MICROS: u64 = 13_000;
    let just_above_two_windows =
        |thresholds: &OverloadThresholds| thresholds.window * 2 + Duration::from_millis(1);
    let late = Duration::from_millis(300);
    let mut pump = Pump::new();
    pump.thresholds.entry_interval = just_above_two_windows(&pump.thresholds);

    assert_eq!(pump.run(21, PERIOD_MICROS, late), []);
    assert_eq!(entered(&pump.run(10, PERIOD_MICROS, late)), 1);

    let mut recovering = Pump::overloaded();
    recovering.thresholds.recovery_interval = just_above_two_windows(&recovering.thresholds);
    // The overload leaves an open window, which is late.
    while recovering.detector.run_since.is_none() {
        assert_eq!(recovering.run_tick(PERIOD_MICROS, Duration::ZERO), None);
    }
    assert_eq!(recovering.run(11, PERIOD_MICROS, Duration::ZERO), []);
    assert_eq!(
        recovered(&recovering.run(10, PERIOD_MICROS, Duration::ZERO)),
        1
    );
}

#[test]
fn given_a_pump_that_stalls_for_the_entry_interval_when_it_ticks_again_should_overload() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(30, 30 * SECOND_MICROS, Duration::from_secs(30));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
}

#[test]
fn given_an_overloaded_pump_when_calm_for_less_than_the_recovery_interval_should_stay_overloaded() {
    let mut pump = Pump::overloaded();

    let transitions = pump.healthy(55);

    assert_eq!(transitions, []);
    assert!(pump.detector.overloaded());
}

#[test]
fn given_an_overloaded_pump_when_calm_for_the_recovery_interval_should_recover() {
    let mut pump = Pump::overloaded();

    let transitions = pump.healthy(80);

    assert_eq!(recovered(&transitions), 1, "{transitions:?}");
    assert!(!pump.detector.overloaded());
}

#[test]
fn given_a_recovering_pump_when_one_window_is_late_should_restart_the_calm_run() {
    let mut pump = Pump::overloaded();
    assert_eq!(pump.healthy(40), []);

    // Late enough to block recovery, too early to enter an overload.
    assert_eq!(pump.run(10, TICK_MICROS, Duration::from_millis(50)), []);
    let transitions = pump.healthy(50);

    assert_eq!(transitions, []);
    assert!(pump.detector.overloaded());
    assert_eq!(recovered(&pump.healthy(20)), 1);
}

#[test]
fn given_a_zero_window_when_ticks_run_late_should_never_overload() {
    let mut pump = Pump::new();
    pump.thresholds.window = Duration::ZERO;

    let transitions = pump.run(60, 5 * TICK_MICROS, Duration::from_secs(1));

    assert_eq!(transitions, []);
    assert!(!pump.detector.overloaded());
}

#[test]
fn given_late_windows_before_a_pause_when_ticks_resume_late_should_start_the_run_again() {
    let mut pump = Pump::new();
    assert_eq!(pump.run(25, 2 * TICK_MICROS, Duration::ZERO), []);

    pump.detector.pause();
    let transitions = pump.run(25, 2 * TICK_MICROS, Duration::ZERO);

    assert_eq!(transitions, []);
}

#[test]
fn given_a_paused_detector_when_ticks_resume_should_not_count_the_pause_as_missed_ticks() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    pump.detector.pause();
    pump.now_micros += 60 * SECOND_MICROS;
    let transitions = pump.healthy(30);

    assert_eq!(transitions, []);
}
