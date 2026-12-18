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

/// `iggy cluster admit`: admit a node as a nonvoting learner.
pub mod admit_cluster_node;
/// `iggy cluster cancel`: cancel a pending admission.
pub mod cancel_cluster_admission;
/// `iggy cluster members`: the nodes and their observed state.
pub mod get_cluster_members;
/// `iggy cluster metadata`: the cluster name and its nodes.
pub mod get_cluster_metadata;
/// `iggy cluster operation`: one cluster operation and its partition groups.
pub mod get_cluster_operation;
/// `iggy cluster migration`: the steps of a migration export.
pub mod migrate_cluster;
/// Commands that change partition placements and metadata voters.
pub mod place_cluster_partitions;

use crate::commands::cli_command::PRINT_TARGET;
use anyhow::Context;
use iggy_common::{Client, ClusterMembers, PageQuery};
use tracing::{Level, event};

async fn cluster_revision(client: &dyn Client) -> anyhow::Result<ClusterMembers> {
    client
        .get_cluster_members_page(&PageQuery {
            limit: 1,
            ..PageQuery::default()
        })
        .await
        .context("Problem reading the cluster revision")
}

fn print_result(quiet: bool, message: std::fmt::Arguments<'_>) {
    if quiet {
        println!("{message}");
    } else {
        event!(target: PRINT_TARGET, Level::INFO, "{message}");
    }
}
