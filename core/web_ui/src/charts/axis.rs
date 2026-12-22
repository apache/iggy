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

//! The geometry of a plot and the ticks of its axes.

use chrono::DateTime;

use super::unit::Unit;

pub const LEFT: f64 = 72.0;
const RIGHT: f64 = 8.0;
pub const TOP: f64 = 8.0;
const BOTTOM: f64 = 20.0;
/// The least width of a time label with the space around it.
const TIME_LABEL_WIDTH: f64 = 84.0;
/// A zoom to less than this holds a poll at most.
const MIN_ZOOM_MS: f64 = 2_000.0;

const SECOND_MS: f64 = 1_000.0;
const MINUTE_MS: f64 = 60.0 * SECOND_MS;
const HOUR_MS: f64 = 60.0 * MINUTE_MS;
const DAY_MS: f64 = 24.0 * HOUR_MS;
/// Steps that a clock reads in, up to a day.
const TIME_STEPS_MS: [f64; 17] = [
    SECOND_MS,
    2.0 * SECOND_MS,
    5.0 * SECOND_MS,
    10.0 * SECOND_MS,
    15.0 * SECOND_MS,
    30.0 * SECOND_MS,
    MINUTE_MS,
    2.0 * MINUTE_MS,
    5.0 * MINUTE_MS,
    10.0 * MINUTE_MS,
    15.0 * MINUTE_MS,
    30.0 * MINUTE_MS,
    HOUR_MS,
    3.0 * HOUR_MS,
    6.0 * HOUR_MS,
    12.0 * HOUR_MS,
    DAY_MS,
];

/// A range of epoch milliseconds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TimeRange {
    pub from: f64,
    pub to: f64,
}

impl TimeRange {
    pub fn contains(self, at_ms: f64) -> bool {
        (self.from..=self.to).contains(&at_ms)
    }

    pub fn overlaps(self, other: Self) -> bool {
        self.from <= other.to && other.from <= self.to
    }

    fn length(self) -> f64 {
        self.to - self.from
    }
}

/// The part of the time axis that the user picked. It stays where it is while
/// new data moves the end of the axis on.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Zoom(Option<TimeRange>);

impl Zoom {
    /// Between two times in either order, widened around their middle when
    /// they are too close to hold more than one poll.
    pub fn between(one: f64, other: f64) -> Self {
        let middle = f64::midpoint(one, other);
        let half = ((one - other).abs() / 2.0).max(MIN_ZOOM_MS / 2.0);
        Self(Some(TimeRange {
            from: middle - half,
            to: middle + half,
        }))
    }

    /// The range to draw of `full`. History is bounded, so a zoom can outlive
    /// all of its data. The whole range then shows again.
    pub fn apply(self, full: TimeRange) -> TimeRange {
        self.active(full).unwrap_or(full)
    }

    pub fn is_active(self, full: TimeRange) -> bool {
        self.active(full).is_some()
    }

    fn active(self, full: TimeRange) -> Option<TimeRange> {
        self.0.filter(|range| range.overlaps(full))
    }
}

/// The data's rectangle in a canvas, in CSS pixels, and the times at its
/// edges.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Frame {
    pub width: f64,
    pub height: f64,
    pub range: TimeRange,
}

impl Frame {
    /// `None` when the canvas is too small to draw in.
    pub fn new((width, height): (f64, f64), range: TimeRange) -> Option<Self> {
        let frame = Self {
            width: width - LEFT - RIGHT,
            height: height - TOP - BOTTOM,
            // One poll has no length, and a scale cannot divide by zero.
            range: TimeRange {
                from: range.from,
                to: range.to.max(range.from + 1.0),
            },
        };
        (frame.width > 0.0 && frame.height > 0.0).then_some(frame)
    }

    pub const fn bottom(&self) -> f64 {
        TOP + self.height
    }

    pub const fn right(&self) -> f64 {
        LEFT + self.width
    }

    pub fn x(&self, at_ms: f64) -> f64 {
        (at_ms - self.range.from).mul_add(self.width / self.range.length(), LEFT)
    }

    pub fn has_x(&self, x: f64) -> bool {
        (LEFT..=self.right()).contains(&x)
    }

    /// The time at `x`, or at the nearer edge for an `x` outside the data.
    pub fn time_at(&self, x: f64) -> f64 {
        let part = (x.clamp(LEFT, self.right()) - LEFT) / self.width;
        self.range.length().mul_add(part, self.range.from)
    }

    /// The pixel `part` of the way up the data.
    pub fn y(&self, part: f64) -> f64 {
        (1.0 - part).mul_add(self.height, TOP)
    }

    /// How far up the data `y` is, `None` outside it.
    pub fn part_at(&self, y: f64) -> Option<f64> {
        let part = 1.0 - (y - TOP) / self.height;
        (0.0..=1.0).contains(&part).then_some(part)
    }

    /// Round times with their labels, as many as fit.
    pub fn time_ticks(&self) -> Vec<(f64, String)> {
        let length = self.range.length();
        let fitting = (self.width / TIME_LABEL_WIDTH).max(1.0);
        let step = TIME_STEPS_MS
            .into_iter()
            .find(|step| length / step <= fitting)
            .unwrap_or_else(|| round_step(length / DAY_MS, fitting).max(1.0) * DAY_MS);
        std::iter::successors(Some((self.range.from / step).ceil()), |tick| {
            Some(tick + 1.0)
        })
        .map(|tick| tick * step)
        .take_while(|at_ms| self.range.contains(*at_ms))
        .map(|at_ms| (at_ms, self.time_label(at_ms, step >= MINUTE_MS)))
        .collect()
    }

    /// The time in UTC, as the other pages show it, with the date once the
    /// axis is longer than a day.
    pub fn time_text(&self, at_ms: f64) -> String {
        self.time_label(at_ms, false)
    }

    fn time_label(&self, at_ms: f64, whole_minutes: bool) -> String {
        let pattern = match (self.range.length() > DAY_MS, whole_minutes) {
            (true, _) => "%m-%d %H:%M",
            (false, true) => "%H:%M",
            (false, false) => "%H:%M:%S",
        };
        utc(at_ms, pattern)
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "a browser clock in milliseconds is far below 2^53, and a cast of \
              any other value saturates"
)]
fn utc(at_ms: f64, pattern: &str) -> String {
    DateTime::from_timestamp_millis(at_ms as i64)
        .map_or_else(String::new, |time| time.format(pattern).to_string())
}

/// A round step (1, 2 or 5 times a power of ten) that cuts `span` into at
/// most `parts`.
fn round_step(span: f64, parts: f64) -> f64 {
    if !(span.is_finite() && span > 0.0) {
        return 1.0;
    }
    let rough = span / parts;
    let magnitude = 10_f64.powf(rough.log10().floor());
    [1.0, 2.0, 5.0, 10.0]
        .into_iter()
        .map(|factor| factor * magnitude)
        // The quotient can land a hair above a step that fits exactly.
        .find(|step| *step >= rough * (1.0 - 1e-9))
        .unwrap_or(10.0 * magnitude)
}

/// The ticks from zero, or from below the lowest value, to at least the
/// highest one.
pub fn value_ticks(unit: Unit, lowest: f64, highest: f64, parts: f64) -> Vec<f64> {
    let low = lowest.min(0.0);
    let high = if highest > low { highest } else { low + 1.0 };
    let scale = unit.scale(high);
    let step = round_step((high - low) / scale, parts) * scale;
    // Whole steps, because adding the step up would add its rounding up.
    std::iter::successors(Some((low / step).floor()), |tick| {
        (tick * step < high).then_some(tick + 1.0)
    })
    .map(|tick| tick * step)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: TimeRange = TimeRange {
        from: 0.0,
        to: 100_000.0,
    };

    fn labels(range: TimeRange, width: f64) -> Vec<String> {
        Frame::new((LEFT + RIGHT + width, 200.0), range)
            .unwrap()
            .time_ticks()
            .into_iter()
            .map(|(_, label)| label)
            .collect()
    }

    #[test]
    fn given_range_when_choosing_ticks_should_cover_it_with_round_steps() {
        let ticks = |lowest, highest| value_ticks(Unit::Plain, lowest, highest, 4.0);
        assert_eq!(ticks(0.0, 9.0), [0.0, 5.0, 10.0]);
        assert_eq!(ticks(3.0, 100.0), [0.0, 50.0, 100.0]);
        assert_eq!(ticks(0.0, 0.0), [0.0, 0.5, 1.0]);
        assert_eq!(ticks(-3.0, 1.0), [-3.0, -2.0, -1.0, 0.0, 1.0]);
        assert_eq!(ticks(f64::INFINITY, f64::NEG_INFINITY).len(), 3);
    }

    #[test]
    fn given_bytes_when_choosing_ticks_should_use_round_binary_steps() {
        let gib = 1024.0 * 1024.0 * 1024.0;
        let texts: Vec<_> = value_ticks(Unit::Bytes, 0.0, 300.5 * gib, 4.0)
            .into_iter()
            .map(|tick| Unit::Bytes.text(tick))
            .collect();
        assert_eq!(
            texts,
            [
                "0 B",
                "100.00 GiB",
                "200.00 GiB",
                "300.00 GiB",
                "400.00 GiB"
            ]
        );
    }

    #[test]
    fn given_time_range_when_choosing_ticks_should_use_round_clock_times() {
        let range = |from, to| TimeRange { from, to };
        assert_eq!(
            labels(range(3_000.0, 43_000.0), 400.0),
            ["00:00:10", "00:00:20", "00:00:30", "00:00:40"]
        );
        assert_eq!(
            labels(range(0.0, 20.0 * MINUTE_MS), 400.0),
            ["00:00", "00:05", "00:10", "00:15", "00:20"]
        );
        assert_eq!(
            labels(range(0.0, 2.0 * DAY_MS), 400.0),
            [
                "01-01 00:00",
                "01-01 12:00",
                "01-02 00:00",
                "01-02 12:00",
                "01-03 00:00"
            ]
        );
    }

    #[test]
    fn given_drag_in_either_direction_when_zooming_should_give_the_same_range() {
        let zoom = Zoom::between(30_000.0, 10_000.0);
        assert_eq!(zoom, Zoom::between(10_000.0, 30_000.0));
        let range = zoom.apply(FULL);
        assert_eq!((range.from, range.to), (10_000.0, 30_000.0));
    }

    #[test]
    fn given_new_data_when_zoomed_should_hold_the_range() {
        let zoom = Zoom::between(10_000.0, 30_000.0);
        let later = TimeRange {
            from: 20_000.0,
            to: 120_000.0,
        };
        assert_eq!(zoom.apply(later), zoom.apply(FULL));
    }

    #[test]
    fn given_zoom_whose_data_is_gone_when_applying_should_show_everything() {
        let zoom = Zoom::between(10_000.0, 30_000.0);
        let later = TimeRange {
            from: 40_000.0,
            to: 140_000.0,
        };
        assert!(!zoom.is_active(later));
        assert_eq!(zoom.apply(later), later);
    }

    #[test]
    fn given_short_drag_when_zooming_should_widen_it_around_its_middle() {
        let range = Zoom::between(50_000.0, 50_100.0).apply(FULL);
        assert_eq!((range.from, range.to), (49_050.0, 51_050.0));
    }

    #[test]
    fn given_pixel_when_mapping_should_round_trip_and_clamp() {
        let frame = Frame::new((LEFT + RIGHT + 100.0, 128.0), FULL).unwrap();
        assert!((frame.time_at(frame.x(25_000.0)) - 25_000.0).abs() < 1e-6);
        assert!((frame.time_at(0.0) - FULL.from).abs() < 1e-6);
        assert!((frame.time_at(1e6) - FULL.to).abs() < 1e-6);
        assert_eq!(Frame::new((LEFT, 200.0), FULL), None);
    }
}
