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

//! Types and rules that the bench dashboard server and its frontend share.
//!
//! The server reads the iggy-bench and OMB results and sends summaries of them. The frontend draws
//! the pages from these summaries. Both take the models, labels and comparison rules from here, so
//! a run reads the same on every page and in every link preview.

pub mod card;
pub mod config;
pub mod delta;
pub mod embed;
pub mod format;
pub mod github;
pub mod head;
pub mod headline;
pub mod history;
pub mod html;
pub mod identity;
pub mod labels;
pub mod metrics;
pub mod omb;
pub mod pages;
pub mod series;
pub mod subtext;
pub mod summary;
#[cfg(test)]
mod test_fixtures;

use bench_report::{
    cluster::BenchmarkClusterInfo, group_metrics_summary::BenchmarkGroupMetricsSummary,
    hardware::BenchmarkHardware, individual_metrics_summary::BenchmarkIndividualMetricsSummary,
    latency_distribution::LatencyDistribution, params::BenchmarkParams,
    server_stats::BenchmarkServerStats,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A light version of the benchmark report that doesn't include the time series
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Default)]
pub struct BenchmarkReportLight {
    /// RFC 3339 time at which the bench built the report after the run, for example
    /// `2026-11-04T08:40:16.110756+00:00`, or `unknown`.
    pub timestamp: String,
    /// Identifier of the run. Page and embed links name the run by it.
    pub uuid: Uuid,
    /// Statistics that the server reported after the run.
    pub server_stats: BenchmarkServerStats,
    /// Arguments of the run.
    pub params: BenchmarkParams,
    /// Cluster topology, present only for cluster benchmarks (None = single node)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<BenchmarkClusterInfo>,
    /// The machine that ran the bench. In a cluster run, the server nodes are other machines.
    pub hardware: BenchmarkHardware,
    /// Metrics of each actor group, in report order.
    pub group_metrics: Vec<BenchmarkGroupMetricsLight>,
    /// Metrics of each actor, in report order.
    pub individual_metrics: Vec<BenchmarkIndividualMetricsLight>,
}

/// Same as `BenchmarkGroupMetrics`, but without the time series
#[derive(Debug, Serialize, Clone, PartialEq, Deserialize)]
pub struct BenchmarkGroupMetricsLight {
    /// Summary numbers of the group.
    pub summary: BenchmarkGroupMetricsSummary,
    /// Distribution of the batch latencies of the group. `None` when the group has no latency,
    /// and in reports written before the field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_distribution: Option<LatencyDistribution>,
}

impl BenchmarkReportLight {
    /// Whether any group has a latency distribution, so the run can show the distribution chart.
    #[must_use]
    pub fn has_latency_distribution(&self) -> bool {
        self.group_metrics
            .iter()
            .any(|gm| gm.latency_distribution.is_some())
    }
}

/// Same as `BenchmarkIndividualMetrics`, but without the time series
#[derive(Debug, Clone, Serialize, PartialEq, Deserialize)]
pub struct BenchmarkIndividualMetricsLight {
    pub(crate) summary: BenchmarkIndividualMetricsSummary,
}
