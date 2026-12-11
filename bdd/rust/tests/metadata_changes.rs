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

//! Cucumber runner for `bdd/scenarios/metadata_changes.feature`.
//!
//! The steps drive the Rust SDK against the servers that
//! `scripts/run-bdd-tests.sh` starts.

#![expect(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption"
)]

pub(crate) mod common;
pub(crate) mod helpers;
pub(crate) mod steps;

use crate::common::global_context::GlobalContext;
use cucumber::World;

#[tokio::main]
async fn main() {
    // Every scenario follows the one server-wide change log, and a stream id one scenario
    // frees can be reused by another, so the scenarios run one at a time.
    GlobalContext::cucumber()
        .max_concurrent_scenarios(1)
        .fail_on_skipped()
        .run_and_exit("../../bdd/scenarios/metadata_changes.feature")
        .await;
}
