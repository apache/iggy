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

/// The role of one benchmark actor.
pub mod actor_kind;
/// The benchmark scenario of a run.
pub mod benchmark_kind;
/// The cluster that a run measured.
pub mod cluster;
/// Metrics of all actors of one kind together.
pub mod group_metrics;
/// The actor kinds that a group holds.
pub mod group_metrics_kind;
/// Summary numbers of a group.
pub mod group_metrics_summary;
/// The machine that ran the benchmark.
pub mod hardware;
/// Metrics of one actor.
pub mod individual_metrics;
/// Summary numbers of one actor.
pub mod individual_metrics_summary;
/// Latency histogram, fitted curve and percentiles of a group.
pub mod latency_distribution;
/// A size argument that is one value or a range.
pub mod numeric_parameter;
pub mod options;
/// The arguments of a run.
pub mod params;
/// The whole report of one run, the root of `report.json`.
pub mod report;
/// Server statistics at the end of a run.
pub mod server_stats;
/// Metrics over the time of a run.
pub mod time_series;
/// The client transport of a run.
pub mod transport;
