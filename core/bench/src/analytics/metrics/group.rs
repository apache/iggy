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

use super::latency_distribution::compute_latency_distribution;
use crate::analytics::time_series::{
    calculator::TimeSeriesCalculator,
    processors::{TimeSeriesProcessor, moving_average::MovingAverageProcessor},
};
use bench_report::{
    actor_kind::ActorKind,
    group_metrics::BenchmarkGroupMetrics,
    group_metrics_kind::GroupMetricsKind,
    group_metrics_summary::BenchmarkGroupMetricsSummary,
    individual_metrics::BenchmarkIndividualMetrics,
    time_series::{TimeSeries, TimeSeriesKind},
    utils::std_dev_values,
};
use std::cmp::Ordering;
use std::thread;

pub fn from_producers_and_consumers_statistics(
    producers_stats: &[BenchmarkIndividualMetrics],
    consumers_stats: &[BenchmarkIndividualMetrics],
    moving_average_window: u32,
) -> Option<BenchmarkGroupMetrics> {
    let mut summary = from_individual_metrics(
        &[producers_stats, consumers_stats].concat(),
        moving_average_window,
    )?;
    summary.summary.kind = GroupMetricsKind::ProducersAndConsumers;
    Some(summary)
}

pub fn from_individual_metrics(
    stats: &[BenchmarkIndividualMetrics],
    moving_average_window: u32,
) -> Option<BenchmarkGroupMetrics> {
    let first = stats.first()?;
    let throughput_metrics = calculate_throughput_metrics(stats);
    let latency_metrics = calculate_latency_metrics(stats);
    let kind = determine_group_kind(first);
    let time_series = calculate_group_time_series(stats, moving_average_window);
    let (min_latency_ms, max_latency_ms) = calculate_min_max_latencies(stats);

    let mut all_latencies: Vec<f64> = stats
        .iter()
        .flat_map(|s| s.raw_latencies_ms.iter().copied())
        .collect();
    all_latencies.sort_unstable_by(f64::total_cmp);

    let latency_distribution = if all_latencies.is_empty() {
        None
    } else {
        Some(compute_latency_distribution(&all_latencies))
    };

    let summary = BenchmarkGroupMetricsSummary {
        kind,
        total_throughput_megabytes_per_second: throughput_metrics.total_megabytes_per_sec,
        total_throughput_messages_per_second: throughput_metrics.total_messages_per_sec,
        average_throughput_megabytes_per_second: throughput_metrics.average_megabytes_per_sec,
        average_throughput_messages_per_second: throughput_metrics.average_messages_per_sec,
        average_p50_latency_ms: latency_metrics.p50,
        average_p90_latency_ms: latency_metrics.p90,
        average_p95_latency_ms: latency_metrics.p95,
        average_p99_latency_ms: latency_metrics.p99,
        average_p999_latency_ms: latency_metrics.p999,
        average_p9999_latency_ms: latency_metrics.p9999,
        average_latency_ms: latency_metrics.average,
        average_median_latency_ms: latency_metrics.median,
        min_latency_ms,
        max_latency_ms,
        std_dev_latency_ms: std_dev_values(&all_latencies).unwrap_or(0.0),
    };

    Some(BenchmarkGroupMetrics {
        summary,
        avg_throughput_mb_ts: time_series.0,
        avg_throughput_msg_ts: time_series.1,
        avg_latency_ts: time_series.2,
        latency_distribution,
    })
}

#[expect(
    clippy::struct_field_names,
    reason = "the shared `per_sec` postfix is the unit of every field"
)]
struct ThroughputMetrics {
    total_megabytes_per_sec: f64,
    total_messages_per_sec: f64,
    average_megabytes_per_sec: f64,
    average_messages_per_sec: f64,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
fn calculate_throughput_metrics(stats: &[BenchmarkIndividualMetrics]) -> ThroughputMetrics {
    let count = stats.len() as f64;
    let total_mb_per_sec = stats
        .iter()
        .map(|r| r.summary.throughput_megabytes_per_second)
        .sum();
    let total_msg_per_sec = stats
        .iter()
        .map(|r| r.summary.throughput_messages_per_second)
        .sum();

    ThroughputMetrics {
        total_megabytes_per_sec: total_mb_per_sec,
        total_messages_per_sec: total_msg_per_sec,
        average_megabytes_per_sec: total_mb_per_sec / count,
        average_messages_per_sec: total_msg_per_sec / count,
    }
}

struct LatencyMetrics {
    p50: f64,
    p90: f64,
    p95: f64,
    p99: f64,
    p999: f64,
    p9999: f64,
    average: f64,
    median: f64,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "`f64` holds integers up to 2^53 exactly, far above the counts, bytes and microseconds of one run"
)]
fn calculate_latency_metrics(stats: &[BenchmarkIndividualMetrics]) -> LatencyMetrics {
    let count = stats.len() as f64;

    LatencyMetrics {
        p50: stats.iter().map(|r| r.summary.p50_latency_ms).sum::<f64>() / count,
        p90: stats.iter().map(|r| r.summary.p90_latency_ms).sum::<f64>() / count,
        p95: stats.iter().map(|r| r.summary.p95_latency_ms).sum::<f64>() / count,
        p99: stats.iter().map(|r| r.summary.p99_latency_ms).sum::<f64>() / count,
        p999: stats.iter().map(|r| r.summary.p999_latency_ms).sum::<f64>() / count,
        p9999: stats
            .iter()
            .map(|r| r.summary.p9999_latency_ms)
            .sum::<f64>()
            / count,
        average: stats.iter().map(|r| r.summary.avg_latency_ms).sum::<f64>() / count,
        median: stats
            .iter()
            .map(|r| r.summary.median_latency_ms)
            .sum::<f64>()
            / count,
    }
}

const fn determine_group_kind(first: &BenchmarkIndividualMetrics) -> GroupMetricsKind {
    match first.summary.actor_kind {
        ActorKind::Producer => GroupMetricsKind::Producers,
        ActorKind::Consumer => GroupMetricsKind::Consumers,
        ActorKind::ProducingConsumer => GroupMetricsKind::ProducingConsumers,
    }
}

#[expect(
    clippy::expect_used,
    reason = "a worker panics only on a bug, and the report has no time series without it"
)]
fn calculate_group_time_series(
    stats: &[BenchmarkIndividualMetrics],
    moving_average_window: u32,
) -> (TimeSeries, TimeSeries, TimeSeries) {
    let sma = MovingAverageProcessor::new(moving_average_window as usize);

    thread::scope(|scope| {
        let mut join_handles = Vec::new();

        join_handles.push(scope.spawn(|| {
            let avg_throughput_mb_ts = TimeSeriesCalculator::aggregate_sum(
                &stats
                    .iter()
                    .map(|r| r.throughput_mb_ts.clone())
                    .collect::<Vec<_>>(),
            );
            sma.process(&avg_throughput_mb_ts)
        }));
        join_handles.push(scope.spawn(|| {
            let avg_throughput_msg_ts = TimeSeriesCalculator::aggregate_sum(
                &stats
                    .iter()
                    .map(|r| r.throughput_msg_ts.clone())
                    .collect::<Vec<_>>(),
            );
            sma.process(&avg_throughput_msg_ts)
        }));
        join_handles.push(scope.spawn(|| {
            let avg_latency_ts = TimeSeriesCalculator::aggregate_avg(
                &stats
                    .iter()
                    .map(|r| r.latency_ts.clone())
                    .collect::<Vec<_>>(),
            );
            sma.process(&avg_latency_ts)
        }));

        let mut time_series: Vec<_> = join_handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .expect("Should not fail to compute aggregated time series")
            })
            .collect();

        (
            extract_time_series_of_kind(&mut time_series, TimeSeriesKind::ThroughputMB),
            extract_time_series_of_kind(&mut time_series, TimeSeriesKind::ThroughputMsg),
            extract_time_series_of_kind(&mut time_series, TimeSeriesKind::Latency),
        )
    })
}

#[expect(
    clippy::expect_used,
    reason = "the three workers of `calculate_group_time_series` return one series of each kind while the first actor of the group has records"
)]
fn extract_time_series_of_kind(
    ts_vec: &mut Vec<TimeSeries>,
    target_kind: TimeSeriesKind,
) -> TimeSeries {
    let position = ts_vec
        .iter()
        .position(|ts| ts.kind == target_kind)
        .expect("Should be able to find TimeSeries of target kind");
    ts_vec.swap_remove(position)
}

fn calculate_min_max_latencies(stats: &[BenchmarkIndividualMetrics]) -> (f64, f64) {
    let min_latency_ms = stats
        .iter()
        .map(|s| s.summary.min_latency_ms)
        .min_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal))
        .unwrap_or(0.0);

    let max_latency_ms = stats
        .iter()
        .map(|s| s.summary.max_latency_ms)
        .max_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal))
        .unwrap_or(0.0);

    (min_latency_ms, max_latency_ms)
}
