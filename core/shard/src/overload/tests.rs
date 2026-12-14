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
            self.now_micros += period_micros;
            transitions.extend(self.detector.record_tick(
                &self.thresholds,
                self.now_micros,
                lateness,
            ));
        }
        transitions
    }

    fn healthy(&mut self, seconds: u64) -> Vec<OverloadTransition> {
        self.run(seconds, TICK_MICROS, Duration::from_micros(200))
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
fn given_fewer_ticks_than_the_minimum_when_a_window_closes_should_overload() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(25, 2 * TICK_MICROS, Duration::from_millis(1));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
    let Some(OverloadTransition::Entered(window)) = transitions.first() else {
        panic!("{transitions:?}");
    };
    assert!(window.ticks_run_percent < 70, "{window:?}");
    assert!(pump.detector.overloaded());
}

#[test]
fn given_a_late_tail_above_the_maximum_when_a_window_closes_should_overload() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(15, TICK_MICROS, Duration::from_millis(300));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
    assert!(pump.detector.overloaded());
}

#[test]
fn given_a_pump_that_stalls_longer_than_a_window_when_it_ticks_again_should_overload() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    let transitions = pump.run(30, 30 * SECOND_MICROS, Duration::from_secs(30));

    assert_eq!(entered(&transitions), 1, "{transitions:?}");
}

#[test]
fn given_an_overloaded_pump_when_calm_for_less_than_the_recovery_interval_should_stay_overloaded() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(1), []);
    assert_eq!(entered(&pump.run(20, 2 * TICK_MICROS, Duration::ZERO)), 1);

    let transitions = pump.healthy(55);

    assert_eq!(transitions, []);
    assert!(pump.detector.overloaded());
}

#[test]
fn given_an_overloaded_pump_when_calm_for_the_recovery_interval_should_recover() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(1), []);
    assert_eq!(entered(&pump.run(20, 2 * TICK_MICROS, Duration::ZERO)), 1);

    let transitions = pump.healthy(80);

    assert_eq!(recovered(&transitions), 1, "{transitions:?}");
    assert!(!pump.detector.overloaded());
}

#[test]
fn given_a_recovering_pump_when_one_window_is_late_should_restart_the_calm_run() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(1), []);
    assert_eq!(entered(&pump.run(20, 2 * TICK_MICROS, Duration::ZERO)), 1);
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
fn given_a_paused_detector_when_ticks_resume_should_not_count_the_pause_as_missed_ticks() {
    let mut pump = Pump::new();
    assert_eq!(pump.healthy(5), []);

    pump.detector.pause();
    pump.now_micros += 60 * SECOND_MICROS;
    let transitions = pump.healthy(30);

    assert_eq!(transitions, []);
}
