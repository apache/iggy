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

//! Shared wire primitives reused across request and response types.

/// Acknowledgement level of consumer offset writes.
pub mod ack_level;
/// Cluster membership: node endpoints, the observation block and the codes of the cluster
/// commands.
pub mod cluster;
/// The consumer of offset and poll commands: a single consumer, a consumer group or an external
/// group.
pub mod consumer;
/// Names and identifiers: [`WireName`](identifier::WireName) and the numeric or named
/// [`WireIdentifier`](identifier::WireIdentifier).
pub mod identifier;
pub mod metadata_changes;
pub mod options;
pub mod page;
/// Partition assignments that the metadata primary chose for a topic or partition create.
pub mod partition_assignment;
/// Partition incarnation context and the consumer group owner fence.
pub mod partition_history;
/// Partition status that a partition primary reports to the metadata primary.
pub mod partition_status;
/// How a send picks its partition.
pub mod partitioning;
/// User permission sets: global, per stream and per topic.
pub mod permissions;
/// Where a poll starts.
pub mod polling_strategy;
pub mod user_headers;
