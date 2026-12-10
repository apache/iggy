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

use crate::analytics::record::BenchmarkRecord;
use crate::analytics::time_series::calculator::TimeSeriesCalculator;
use crate::analytics::time_series::processors::TimeSeriesProcessor;
use crate::analytics::time_series::processors::moving_average::MovingAverageProcessor;
use bench_report::actor_kind::ActorKind;
use bench_report::benchmark_kind::BenchmarkKind;
use bench_report::individual_metrics::BenchmarkIndividualMetrics;
use bench_report::individual_metrics_summary::BenchmarkIndividualMetricsSummary;
use bench_report::time_series::TimeSeries;
use bench_report::utils::std_dev_values;
use iggy::prelude::IggyDuration;

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
pub fn from_records(
    records: &[BenchmarkRecord],
    benchmark_kind: BenchmarkKind,
    actor_kind: ActorKind,
    actor_id: u32,
    sampling_time: IggyDuration,
    moving_average_window: u32,
) -> BenchmarkIndividualMetrics {
    let Some(last_record) = records.last() else {
        return create_empty_metrics(benchmark_kind, actor_kind, actor_id);
    };

    let (
        total_time_secs,
        total_user_data_bytes,
        total_bytes,
        total_messages,
        total_message_batches,
    ) = extract_totals(last_record);

    let (throughput_mb_ts, throughput_msg_ts, latency_ts) =
        calculate_time_series(records, sampling_time, moving_average_window);

    let (throughput_megabytes_per_second, throughput_messages_per_second) = calculate_throughput(
        &throughput_mb_ts,
        &throughput_msg_ts,
        total_time_secs,
        total_user_data_bytes,
        total_messages,
    );

    let mut raw_latencies_ms: Vec<f64> = records
        .iter()
        .map(|r| r.latency_us as f64 / 1_000.0)
        .collect();
    raw_latencies_ms.sort_unstable_by(f64::total_cmp);

    let latency_metrics = calculate_latency_metrics(&raw_latencies_ms);

    BenchmarkIndividualMetrics {
        summary: BenchmarkIndividualMetricsSummary {
            benchmark_kind,
            actor_kind,
            actor_id,
            total_time_secs,
            total_user_data_bytes,
            total_bytes,
            total_messages,
            total_message_batches,
            throughput_megabytes_per_second,
            throughput_messages_per_second,
            p50_latency_ms: latency_metrics.p50,
            p90_latency_ms: latency_metrics.p90,
            p95_latency_ms: latency_metrics.p95,
            p99_latency_ms: latency_metrics.p99,
            p999_latency_ms: latency_metrics.p999,
            p9999_latency_ms: latency_metrics.p9999,
            avg_latency_ms: latency_metrics.avg,
            median_latency_ms: latency_metrics.median,
            min_latency_ms: latency_metrics.min,
            max_latency_ms: latency_metrics.max,
            std_dev_latency_ms: latency_metrics.std_dev,
        },
        throughput_mb_ts,
        throughput_msg_ts,
        latency_ts,
        raw_latencies_ms,
    }
}

fn create_empty_metrics(
    benchmark_kind: BenchmarkKind,
    actor_kind: ActorKind,
    actor_id: u32,
) -> BenchmarkIndividualMetrics {
    BenchmarkIndividualMetrics {
        summary: BenchmarkIndividualMetricsSummary {
            benchmark_kind,
            actor_kind,
            actor_id,
            total_time_secs: 0.0,
            total_user_data_bytes: 0,
            total_bytes: 0,
            total_messages: 0,
            total_message_batches: 0,
            throughput_megabytes_per_second: 0.0,
            throughput_messages_per_second: 0.0,
            p50_latency_ms: 0.0,
            p90_latency_ms: 0.0,
            p95_latency_ms: 0.0,
            p99_latency_ms: 0.0,
            p999_latency_ms: 0.0,
            p9999_latency_ms: 0.0,
            avg_latency_ms: 0.0,
            median_latency_ms: 0.0,
            min_latency_ms: 0.0,
            max_latency_ms: 0.0,
            std_dev_latency_ms: 0.0,
        },
        throughput_mb_ts: TimeSeries::default(),
        throughput_msg_ts: TimeSeries::default(),
        latency_ts: TimeSeries::default(),
        raw_latencies_ms: Vec::new(),
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
fn extract_totals(last_record: &BenchmarkRecord) -> (f64, u64, u64, u64, u64) {
    let total_time_secs = last_record.elapsed_time_us as f64 / 1_000_000.0;
    (
        total_time_secs,
        last_record.user_data_bytes,
        last_record.total_bytes,
        last_record.messages,
        last_record.message_batches,
    )
}

fn calculate_time_series(
    records: &[BenchmarkRecord],
    sampling_time: IggyDuration,
    moving_average_window: u32,
) -> (TimeSeries, TimeSeries, TimeSeries) {
    let throughput_mb_ts = TimeSeriesCalculator::throughput_mb(records, sampling_time);
    let throughput_msg_ts = TimeSeriesCalculator::throughput_msg(records, sampling_time);

    let sma = MovingAverageProcessor::new(moving_average_window as usize);
    let throughput_mb_ts = sma.process(&throughput_mb_ts);
    let throughput_msg_ts = sma.process(&throughput_msg_ts);

    let latency_ts = TimeSeriesCalculator::latency(records, sampling_time);

    (throughput_mb_ts, throughput_msg_ts, latency_ts)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
fn calculate_throughput(
    throughput_mb_ts: &TimeSeries,
    throughput_msg_ts: &TimeSeries,
    total_time_secs: f64,
    total_user_data_bytes: u64,
    total_messages: u64,
) -> (f64, f64) {
    let throughput_megabytes_per_second = if !throughput_mb_ts.points.is_empty() {
        throughput_mb_ts
            .points
            .iter()
            .map(|point| point.value)
            .sum::<f64>()
            / throughput_mb_ts.points.len() as f64
    } else if total_time_secs > 0.0 {
        total_user_data_bytes as f64 / 1_000_000.0 / total_time_secs
    } else {
        0.0
    };

    let throughput_messages_per_second = if !throughput_msg_ts.points.is_empty() {
        throughput_msg_ts
            .points
            .iter()
            .map(|point| point.value)
            .sum::<f64>()
            / throughput_msg_ts.points.len() as f64
    } else if total_time_secs > 0.0 {
        total_messages as f64 / total_time_secs
    } else {
        0.0
    };

    (
        throughput_megabytes_per_second,
        throughput_messages_per_second,
    )
}

struct LatencyMetrics {
    p50: f64,
    p90: f64,
    p95: f64,
    p99: f64,
    p999: f64,
    p9999: f64,
    avg: f64,
    median: f64,
    min: f64,
    max: f64,
    std_dev: f64,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
fn calculate_latency_metrics(sorted_latencies_ms: &[f64]) -> LatencyMetrics {
    let p50 = calculate_percentile(sorted_latencies_ms, 50.0);
    let p90 = calculate_percentile(sorted_latencies_ms, 90.0);
    let p95 = calculate_percentile(sorted_latencies_ms, 95.0);
    let p99 = calculate_percentile(sorted_latencies_ms, 99.0);
    let p999 = calculate_percentile(sorted_latencies_ms, 99.9);
    let p9999 = calculate_percentile(sorted_latencies_ms, 99.99);

    let avg = sorted_latencies_ms.iter().sum::<f64>() / sorted_latencies_ms.len() as f64;
    let len = sorted_latencies_ms.len() / 2;
    let median = if sorted_latencies_ms.len().is_multiple_of(2) {
        f64::midpoint(sorted_latencies_ms[len - 1], sorted_latencies_ms[len])
    } else {
        sorted_latencies_ms[len]
    };

    // Taken from raw samples, not from `latency_ts`: that series is averaged
    // per sampling bucket, which pulls the extremes inside the percentiles.
    let min = sorted_latencies_ms[0];
    let max = sorted_latencies_ms[sorted_latencies_ms.len() - 1];
    let std_dev = std_dev_values(sorted_latencies_ms).unwrap_or(0.0);

    LatencyMetrics {
        p50,
        p90,
        p95,
        p99,
        p999,
        p9999,
        avg,
        median,
        min,
        max,
        std_dev,
    }
}

#[expect(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the rank is clamped to `0..=len - 1`, so it fits `usize`, and a sample count stays far below 2^53"
)]
pub fn calculate_percentile(sorted_data: &[f64], percentile: f64) -> f64 {
    if sorted_data.is_empty() {
        return 0.0;
    }

    let rank = percentile / 100.0 * (sorted_data.len() - 1) as f64;
    let lower = rank.floor().clamp(0.0, (sorted_data.len() - 1) as f64) as usize;
    let upper = rank.ceil().clamp(0.0, (sorted_data.len() - 1) as f64) as usize;

    if upper >= sorted_data.len() {
        return sorted_data[sorted_data.len() - 1];
    }

    let weight = rank - lower as f64;
    sorted_data[lower].mul_add(1.0 - weight, sorted_data[upper] * weight)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn record(elapsed_time_us: u64, latency_us: u64) -> BenchmarkRecord {
        BenchmarkRecord {
            elapsed_time_us,
            latency_us,
            messages: 1,
            message_batches: 1,
            user_data_bytes: 1_000,
            total_bytes: 1_000,
        }
    }

    #[test]
    fn given_latencies_averaged_into_one_bucket_when_building_metrics_should_report_raw_extremes() {
        let records = [
            record(1_000, 1_000),
            record(2_000, 2_000),
            record(3_000, 10_000),
        ];

        let metrics = from_records(
            &records,
            BenchmarkKind::PinnedProducer,
            ActorKind::Producer,
            0,
            IggyDuration::from_str("1s").unwrap(),
            20,
        );

        // A single sampling bucket holds every record, so the series carries
        // only their average and hides both the 1 ms and the 10 ms sample.
        assert_eq!(metrics.latency_ts.points.len(), 1);
        assert!((metrics.latency_ts.points[0].value - 4.333).abs() < 1e-9);

        let summary = &metrics.summary;
        assert!((summary.min_latency_ms - 1.0).abs() < f64::EPSILON);
        assert!((summary.max_latency_ms - 10.0).abs() < f64::EPSILON);
        // Population std dev of [1, 2, 10]; the one-point series would give 0.
        assert!((summary.std_dev_latency_ms - 4.027_682).abs() < 1e-6);
        assert!(summary.min_latency_ms <= summary.p50_latency_ms);
        assert!(summary.max_latency_ms >= summary.p9999_latency_ms);
    }
}
