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

use crate::time_series::{TimePoint, TimeSeries};
use serde::{Serialize, Serializer};
use terminal_size::{Width, terminal_size};

/// Terminal width threshold for switching between narrow and wide table layouts
pub const WIDE_LAYOUT_THRESHOLD: u16 = 140;

/// Width assumed when the output is not a terminal.
const FALLBACK_TERMINAL_WIDTH: u16 = 80;

/// Returns current terminal width in columns
#[must_use]
pub fn get_terminal_width() -> u16 {
    terminal_size().map_or(FALLBACK_TERMINAL_WIDTH, |(Width(w), _)| w)
}

#[cfg_attr(
    target_pointer_width = "64",
    expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde `serialize_with` passes the field by reference"
    )
)]
pub(crate) fn round_float<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_f64(rounded(*value))
}

#[expect(
    clippy::ref_option,
    reason = "serde `serialize_with` passes the field by reference"
)]
pub(crate) fn round_optional_float<S>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    value.map(rounded).serialize(serializer)
}

fn rounded(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

/// Calculate the minimum value from a `TimeSeries`
///
/// Returns None if the `TimeSeries` has no points
#[must_use]
pub(crate) fn min(series: &TimeSeries) -> Option<f64> {
    series
        .points
        .iter()
        .map(|p| p.value)
        .min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
}

/// Calculate the maximum value from a `TimeSeries`
///
/// Returns None if the `TimeSeries` has no points
#[must_use]
pub(crate) fn max(series: &TimeSeries) -> Option<f64> {
    series
        .points
        .iter()
        .map(|p| p.value)
        .max_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
}

/// LTTB (Largest-Triangle-Three-Buckets) downsampling.
///
/// Reduces `points` to at most `threshold` points while preserving visual shape
/// (peaks, valleys, trends). Returns a clone if `points.len() <= threshold`.
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "indexes and counts of an in-memory slice are far below 2^53, so `f64` holds them exactly, and a bucket edge is between 0 and `len - 2`"
)]
#[expect(
    clippy::suboptimal_flops,
    reason = "`mul_add` rounds once, so it could pick other points, and without the `fma` target feature it is a slow software call"
)]
pub fn lttb_downsample(points: &[TimePoint], threshold: usize) -> Vec<TimePoint> {
    let len = points.len();
    if len <= threshold || threshold < 3 {
        return points.to_vec();
    }

    let bucket_count = threshold - 2;
    let bucket_size = (len - 2) as f64 / bucket_count as f64;

    let mut result = Vec::with_capacity(threshold);
    result.push(points[0].clone());

    let mut prev_selected = 0usize;

    for bucket_idx in 0..bucket_count {
        // Compute average of the *next* bucket (used as the third triangle vertex)
        let next_start = ((bucket_idx + 1) as f64 * bucket_size) as usize + 1;
        let next_end = (((bucket_idx + 2) as f64 * bucket_size) as usize + 1).min(len - 1);

        let mut avg_time = 0.0;
        let mut avg_value = 0.0;
        let next_count = (next_end - next_start + 1) as f64;
        for p in &points[next_start..=next_end] {
            avg_time += p.time_s;
            avg_value += p.value;
        }
        avg_time /= next_count;
        avg_value /= next_count;

        // Current bucket range
        let cur_start = (bucket_idx as f64 * bucket_size) as usize + 1;
        let cur_end = next_start;

        // Pick the point in this bucket that forms the largest triangle with
        // the previously selected point and the next-bucket average.
        let prev = &points[prev_selected];
        let mut max_area = -1.0;
        let mut best = cur_start;
        for (i, p) in points[cur_start..cur_end].iter().enumerate() {
            let area = ((prev.time_s - avg_time) * (p.value - prev.value)
                - (prev.time_s - p.time_s) * (avg_value - prev.value))
                .abs();
            if area > max_area {
                max_area = area;
                best = cur_start + i;
            }
        }

        result.push(points[best].clone());
        prev_selected = best;
    }

    result.push(points[len - 1].clone());
    result
}

/// Calculate the population standard deviation of `values`
///
/// Returns None if there are fewer than 2 values
#[must_use]
#[expect(
    clippy::cast_precision_loss,
    reason = "the length of an in-memory slice is far below 2^53, so `f64` holds it exactly"
)]
pub fn std_dev_values(values: &[f64]) -> Option<f64> {
    let count = values.len();

    if count < 2 {
        return None;
    }

    let mean = values.iter().sum::<f64>() / count as f64;

    let variance = values
        .iter()
        .map(|value| {
            let diff = value - mean;
            diff * diff
        })
        .sum::<f64>()
        / count as f64;

    Some(variance.sqrt())
}

/// Calculate the standard deviation of values from a `TimeSeries`
///
/// Returns None if the `TimeSeries` has fewer than 2 points
#[must_use]
pub(crate) fn std_dev(series: &TimeSeries) -> Option<f64> {
    let values: Vec<f64> = series.points.iter().map(|p| p.value).collect();
    std_dev_values(&values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_points(values: impl IntoIterator<Item = f64>) -> Vec<TimePoint> {
        values
            .into_iter()
            .zip(0_u32..)
            .map(|(v, i)| TimePoint::new(f64::from(i), v))
            .collect()
    }

    #[test]
    fn lttb_passthrough_when_below_threshold() {
        let pts = make_points([1.0, 2.0, 3.0]);
        let result = lttb_downsample(&pts, 5);
        assert_eq!(result, pts);
    }

    #[test]
    fn lttb_passthrough_when_equal_to_threshold() {
        let pts = make_points([1.0, 2.0, 3.0, 4.0, 5.0]);
        let result = lttb_downsample(&pts, 5);
        assert_eq!(result, pts);
    }

    #[test]
    fn lttb_reduces_count() {
        let pts = make_points((0..10_000).map(|i| f64::from(i).sin()));
        let result = lttb_downsample(&pts, 100);
        assert_eq!(result.len(), 100);
    }

    #[test]
    fn lttb_preserves_endpoints() {
        let pts = make_points((0..1000).map(|i| f64::from(i) * 0.1));
        let result = lttb_downsample(&pts, 50);
        assert_eq!(result.first().unwrap().time_s, pts.first().unwrap().time_s);
        assert_eq!(result.last().unwrap().time_s, pts.last().unwrap().time_s);
    }

    #[test]
    fn lttb_preserves_peaks() {
        // Triangle wave with clear peaks at indices 50, 150, 250, ...
        let pts: Vec<TimePoint> = (0..500)
            .map(|i| {
                let v = if (i / 50) % 2 == 0 {
                    f64::from(i % 50)
                } else {
                    f64::from(50 - i % 50)
                };
                TimePoint::new(f64::from(i), v)
            })
            .collect();

        let result = lttb_downsample(&pts, 100);
        let result_values: Vec<f64> = result.iter().map(|p| p.value).collect();
        let max_val = result_values
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        // LTTB should retain the peaks (value = 50) in the downsampled output
        assert!(
            (max_val - 50.0).abs() < f64::EPSILON,
            "peak 50.0 not preserved, got max {max_val}"
        );
    }

    #[test]
    fn lttb_edge_cases() {
        assert_eq!(lttb_downsample(&[], 10), Vec::<TimePoint>::new());
        let one = make_points([42.0]);
        assert_eq!(lttb_downsample(&one, 10), one);
        let two = make_points([1.0, 2.0]);
        assert_eq!(lttb_downsample(&two, 10), two);
    }
}
