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

use super::actor_kind::ActorKind;
use crate::benchmark_kind::BenchmarkKind;
use crate::utils::round_float;
use serde::{Deserialize, Serialize};

/// Summary numbers of one actor.
///
/// Throughput counts payload bytes only, in MB/s of 10^6 bytes, and a latency is the time of one
/// batch in ms. `min_latency_ms`, `max_latency_ms` and `std_dev_latency_ms` read as 0 from a
/// report written before they existed, and [`BenchmarkIndividualMetrics`] fills them from its
/// latency series.
///
/// [`BenchmarkIndividualMetrics`]: crate::individual_metrics::BenchmarkIndividualMetrics
#[derive(Debug, Clone, Serialize, PartialEq, Deserialize)]
pub struct BenchmarkIndividualMetricsSummary {
    /// The scenario of the run.
    pub benchmark_kind: BenchmarkKind,
    /// The role of the actor.
    pub actor_kind: ActorKind,
    /// Number of the actor among the actors of its kind, from 1.
    pub actor_id: u32,
    /// Seconds from the start of the actor to its last batch.
    #[serde(serialize_with = "round_float")]
    pub total_time_secs: f64,
    /// Payload bytes that the actor sent or polled.
    pub total_user_data_bytes: u64,
    /// Bytes of the whole messages, headers included, that the actor sent or polled.
    pub total_bytes: u64,
    /// Messages that the actor sent or polled.
    pub total_messages: u64,
    /// Batches that the actor sent or polled, 0 in reports written before the field existed.
    #[serde(default)]
    pub total_message_batches: u64,
    /// Mean of the MB/s series, or the payload over `total_time_secs` when the series is empty.
    #[serde(serialize_with = "round_float")]
    pub throughput_megabytes_per_second: f64,
    /// Mean of the messages per second series, or the messages over `total_time_secs` when the series is empty.
    #[serde(serialize_with = "round_float")]
    pub throughput_messages_per_second: f64,
    /// 50th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p50_latency_ms: f64,
    /// 90th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p90_latency_ms: f64,
    /// 95th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p95_latency_ms: f64,
    /// 99th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p99_latency_ms: f64,
    /// 99.9th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p999_latency_ms: f64,
    /// 99.99th percentile of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub p9999_latency_ms: f64,
    /// Mean of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub avg_latency_ms: f64,
    /// Median of the batch latencies.
    #[serde(serialize_with = "round_float")]
    pub median_latency_ms: f64,
    /// Lowest batch latency.
    #[serde(default, serialize_with = "round_float")]
    pub min_latency_ms: f64,
    /// Highest batch latency.
    #[serde(default, serialize_with = "round_float")]
    pub max_latency_ms: f64,
    /// Population standard deviation of the batch latencies.
    #[serde(default, serialize_with = "round_float")]
    pub std_dev_latency_ms: f64,
}
