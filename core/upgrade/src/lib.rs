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

//! Cluster upgrades and migration between Apache Iggy releases: which route
//! a deployment can take, the evidence each route needs, and the local
//! executor that carries one out under a durable control journal.

/// The read-only assessment: observations, blockers and the plan digest.
pub mod assessment;
/// The build lines and directed steps this build knows.
pub mod catalog;
/// The server operations the rolling controller needs, over the Rust SDK.
pub mod cluster_control;
/// The deployment file: slots, executables, volumes, journal and cluster access.
pub mod deployment;
/// Domain identifiers that keep lifetimes, positions and offsets apart.
pub mod ids;
/// The exclusively locked, checksummed control journal of one deployment.
pub mod journal;
/// The directed support matrix and its route search.
pub mod matrix;
/// The journaled handover of one deployment's state to another and the source's retirement.
pub mod migrate;
/// Transfer records, logical roots, export and import of a migration.
pub mod migration;
/// Build identities and the replica link rule between them.
pub mod release;
/// Coordinated restarts and restores of every slot at one recovery point.
pub mod restart;
/// The one-node-at-a-time rolling controller.
pub mod rolling;
/// The single durable selection of disks and build, and the selectors that carry it.
pub mod selection;
/// Byte-preserving staged copies of stopped trees into new generations.
pub mod staging;
/// The Linux local executor of exactly the configured processes and volumes.
pub mod supervisor;
