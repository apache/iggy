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

//! Shared scope constants - compiled into each integration test binary via `#[path]`.
#![allow(
    dead_code,
    reason = "each test target includes this file through `#[path]` and uses only part of it, \
              and an `expect` is unfulfilled in a target that uses all of it"
)]

use iggy_gateway_kafka::protocol::api::BrokerAdvertise;

/// Scoped API keys exercised by the regression suite.
///
/// Ascending by key, the order `ApiVersions` advertises in regardless of how `SUPPORTED_RANGES` in
/// `src/protocol/api.rs` is declared: the `ApiVersions` tests compare the advertised list row by
/// row against this one.
pub const SCOPED_API_KEYS: &[(i16, &str, i16, i16)] = &[
    (0, "Produce", 3, 9),
    (1, "Fetch", 4, 12),
    (2, "ListOffsets", 1, 7),
    (3, "Metadata", 0, 9),
    (8, "OffsetCommit", 2, 9),
    (9, "OffsetFetch", 1, 9),
    (10, "FindCoordinator", 0, 4),
    (11, "JoinGroup", 0, 9),
    (12, "Heartbeat", 0, 4),
    (13, "LeaveGroup", 0, 5),
    (14, "SyncGroup", 0, 5),
    (15, "DescribeGroups", 0, 6),
    (16, "ListGroups", 0, 5),
    (18, "ApiVersions", 0, 5),
    (19, "CreateTopics", 2, 5),
    (20, "DeleteTopics", 1, 5),
    (22, "InitProducerId", 0, 5),
    (32, "DescribeConfigs", 1, 4),
    (33, "AlterConfigs", 0, 2),
    (35, "DescribeLogDirs", 1, 5),
    (37, "CreatePartitions", 0, 3),
    (42, "DeleteGroups", 0, 2),
    (44, "IncrementalAlterConfigs", 0, 1),
    (47, "OffsetDelete", 0, 0),
    (60, "DescribeCluster", 0, 2),
];

pub fn default_broker() -> BrokerAdvertise {
    BrokerAdvertise::default()
}
