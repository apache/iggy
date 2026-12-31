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

use crate::utils::{round_float, round_optional_float};
use serde::{Deserialize, Serialize};

/// Distribution of the batch latencies of all actors of a group.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LatencyDistribution {
    /// Histogram bins of equal width in ascending order, from the lowest latency to 1.5 times p99
    /// or to the highest latency, whichever is lower. The last bin also counts the latencies above
    /// that range.
    pub bins: Vec<HistogramBin>,
    /// Log-normal fit of the latencies, drawn over the histogram.
    pub log_normal_params: LogNormalParams,
    /// Percentiles of the latencies.
    pub percentiles: DistributionPercentiles,
}

/// One bin of a latency histogram.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HistogramBin {
    /// Lower edge of the bin in ms.
    #[serde(serialize_with = "round_float")]
    pub edge_ms: f64,
    /// Latencies in the bin divided by all latencies and by the bin width, in 1/ms, the scale of
    /// the fitted curve. A group whose latencies are all equal has one bin with density 1.
    #[serde(serialize_with = "round_float")]
    pub density: f64,
}

/// Parameters of a log-normal distribution of latencies in ms.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LogNormalParams {
    /// Mean of the natural log of the latencies.
    #[serde(serialize_with = "round_float")]
    pub mu: f64,
    /// Standard deviation of the natural log of the latencies.
    #[serde(serialize_with = "round_float")]
    pub sigma: f64,
}

/// Latency percentiles of a group in ms.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DistributionPercentiles {
    /// 5th percentile.
    #[serde(serialize_with = "round_float")]
    pub p05_ms: f64,
    /// 50th percentile.
    #[serde(serialize_with = "round_float")]
    pub p50_ms: f64,
    /// 95th percentile.
    #[serde(serialize_with = "round_float")]
    pub p95_ms: f64,
    /// 99th percentile.
    #[serde(serialize_with = "round_float")]
    pub p99_ms: f64,
    /// 99.9th percentile, absent in older reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "round_optional_float"
    )]
    pub p999_ms: Option<f64>,
    /// 99.99th percentile, absent in older reports.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "round_optional_float"
    )]
    pub p9999_ms: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounding_preserves_tail_percentile_order() {
        let percentiles = DistributionPercentiles {
            p05_ms: 1.0005,
            p50_ms: 1.005,
            p95_ms: 1.0095,
            p99_ms: 1.0099,
            p999_ms: Some(1.009_99),
            p9999_ms: Some(1.009_999),
        };
        let report = serde_json::to_value(percentiles).unwrap();
        assert_eq!(report["p99_ms"], 1.010);
        assert_eq!(report["p999_ms"], report["p99_ms"]);
        assert_eq!(report["p9999_ms"], report["p99_ms"]);
    }

    #[test]
    fn older_reports_keep_unknown_tail_percentiles_absent() {
        let legacy = serde_json::json!({
            "p05_ms": 0.1, "p50_ms": 0.2, "p95_ms": 0.5, "p99_ms": 1.0,
        });
        let parsed: DistributionPercentiles = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(parsed.p999_ms, None);
        assert_eq!(parsed.p9999_ms, None);
        assert_eq!(serde_json::to_value(parsed).unwrap(), legacy);
    }
}
