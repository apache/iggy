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

use super::cluster::BenchmarkClusterInfo;
use super::server_stats::BenchmarkServerStats;
use crate::group_metrics::BenchmarkGroupMetrics;
use crate::individual_metrics::BenchmarkIndividualMetrics;
use crate::types::hardware::BenchmarkHardware;
use crate::types::params::BenchmarkParams;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;
use uuid::Uuid;

/// File name of the report in the output directory of a run.
const REPORT_FILE_NAME: &str = "report.json";

/// The whole report of one run. `iggy-bench` writes it as `report.json`, and the dashboard reads
/// back the reports of every earlier tool version.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct BenchmarkReport {
    /// Benchmark unique identifier
    pub uuid: Uuid,

    /// RFC 3339 time at which the report was built after the run, or `unknown`
    pub timestamp: String,

    /// Benchmark server statistics
    pub server_stats: BenchmarkServerStats,

    /// Benchmark hardware
    pub hardware: BenchmarkHardware,

    /// Benchmark parameters
    pub params: BenchmarkParams,

    /// Cluster topology, present only for cluster benchmarks (None = single node)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<BenchmarkClusterInfo>,

    /// Benchmark metrics for all actors of same type (all producers, all consumers or all actors)
    pub group_metrics: Vec<BenchmarkGroupMetrics>,

    /// Benchmark metrics per actor (producer/consumer)
    pub individual_metrics: Vec<BenchmarkIndividualMetrics>,
}

impl BenchmarkReport {
    /// Writes the report as `report.json` into `output_dir`, and creates the directory first if it
    /// is missing.
    ///
    /// # Errors
    ///
    /// The directory cannot be created, the report cannot be serialized, or the file cannot be
    /// written.
    pub fn dump_to_json(&self, output_dir: &str) -> io::Result<()> {
        std::fs::create_dir_all(output_dir)?;

        let report_path = Path::new(output_dir).join(REPORT_FILE_NAME);
        let report_json = serde_json::to_string(self)?;
        std::fs::write(report_path, report_json)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::BenchmarkClusterNode;

    #[test]
    fn test_single_node_report_omits_cluster_and_deserializes_to_none() {
        let report = BenchmarkReport::default();
        let json = serde_json::to_string(&report).unwrap();
        assert!(!json.contains("\"cluster\""));

        let decoded: BenchmarkReport = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.cluster, None);
    }

    #[test]
    fn test_cluster_report_round_trip_preserves_data() {
        let report = BenchmarkReport {
            cluster: Some(BenchmarkClusterInfo {
                name: "vsr".to_string(),
                nodes: vec![
                    BenchmarkClusterNode {
                        name: "node-1".to_string(),
                        role: "leader".to_string(),
                        status: "healthy".to_string(),
                    },
                    BenchmarkClusterNode {
                        name: "node-2".to_string(),
                        role: "follower".to_string(),
                        status: "healthy".to_string(),
                    },
                ],
            }),
            ..Default::default()
        };

        let json = serde_json::to_string(&report).unwrap();
        assert!(json.contains("\"cluster\""));

        let decoded: BenchmarkReport = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, report);
    }
}
