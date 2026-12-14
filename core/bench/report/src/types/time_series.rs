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

use serde::{Deserialize, Serialize};

/// One sample of a time series.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TimePoint {
    /// Seconds since the actors started.
    pub time_s: f64,
    /// The sample, in the unit of the series kind.
    pub value: f64,
}

impl TimePoint {
    /// A sample of `value` at `time_s` seconds.
    #[must_use]
    pub const fn new(time_s: f64, value: f64) -> Self {
        Self { time_s, value }
    }
}

/// Samples of one metric over the time of a run, at most one per sampling interval, in time order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TimeSeries {
    /// The samples.
    pub points: Vec<TimePoint>,
    /// The metric of the samples. The report does not store it, so a series read back from JSON
    /// has the default kind.
    #[serde(skip)]
    pub kind: TimeSeriesKind,
}

/// The metric of a time series.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TimeSeriesKind {
    /// Throughput in MB/s of 10^6 payload bytes.
    #[default]
    ThroughputMB,
    /// Throughput in messages per second.
    ThroughputMsg,
    /// Batch latency in ms.
    Latency,
}

/// Most points per chart series, to keep `ECharts` responsive.
pub const MAX_CHART_POINTS: usize = 3000;

impl TimeSeries {
    /// `[time_s, value]` pairs for a chart series, downsampled with LTTB to at most
    /// [`MAX_CHART_POINTS`].
    #[must_use]
    pub(crate) fn as_downsampled_charming_points(&self) -> Vec<Vec<f64>> {
        crate::utils::lttb_downsample(&self.points, MAX_CHART_POINTS)
            .iter()
            .map(|p| vec![p.time_s, p.value])
            .collect()
    }
}
