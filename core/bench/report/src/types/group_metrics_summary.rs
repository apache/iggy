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

use super::group_metrics_kind::GroupMetricsKind;
use crate::utils::round_float;
use serde::{Deserialize, Serialize};

/// Summary numbers of a group.
///
/// Throughput counts payload bytes only, in MB/s of 10^6 bytes, and a latency is the time of one
/// batch in ms. `min_latency_ms`, `max_latency_ms` and `std_dev_latency_ms` read as 0 from a
/// report written before they existed, and [`BenchmarkGroupMetrics`] fills them from its latency
/// series.
///
/// [`BenchmarkGroupMetrics`]: crate::group_metrics::BenchmarkGroupMetrics
#[derive(Debug, Serialize, Clone, PartialEq, Deserialize)]
pub struct BenchmarkGroupMetricsSummary {
    /// The actors that the group holds.
    pub kind: GroupMetricsKind,
    /// Sum of the MB/s of the actors.
    #[serde(serialize_with = "round_float")]
    pub total_throughput_megabytes_per_second: f64,
    /// Sum of the messages per second of the actors.
    #[serde(serialize_with = "round_float")]
    pub total_throughput_messages_per_second: f64,
    /// MB/s per actor: the sum divided by the number of actors.
    #[serde(serialize_with = "round_float")]
    pub average_throughput_megabytes_per_second: f64,
    /// Messages per second per actor: the sum divided by the number of actors.
    #[serde(serialize_with = "round_float")]
    pub average_throughput_messages_per_second: f64,
    /// Mean of the p50 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p50_latency_ms: f64,
    /// Mean of the p90 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p90_latency_ms: f64,
    /// Mean of the p95 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p95_latency_ms: f64,
    /// Mean of the p99 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p99_latency_ms: f64,
    /// Mean of the p99.9 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p999_latency_ms: f64,
    /// Mean of the p99.99 latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_p9999_latency_ms: f64,
    /// Mean of the average latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_latency_ms: f64,
    /// Mean of the median latencies of the actors.
    #[serde(serialize_with = "round_float")]
    pub average_median_latency_ms: f64,
    /// Lowest batch latency of any actor.
    #[serde(default, serialize_with = "round_float")]
    pub min_latency_ms: f64,
    /// Highest batch latency of any actor.
    #[serde(default, serialize_with = "round_float")]
    pub max_latency_ms: f64,
    /// Population standard deviation of the batch latencies of all actors together.
    #[serde(default, serialize_with = "round_float")]
    pub std_dev_latency_ms: f64,
}
