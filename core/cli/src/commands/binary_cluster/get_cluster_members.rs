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

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use crate::commands::utils::list_rows::{ListRows, print_next};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::{Client, ClusterMembers, Page};
use std::mem;
use std::sync::OnceLock;
use tracing::{Level, event};

/// How `iggy cluster members` prints the nodes.
pub enum GetClusterMembersOutput {
    /// A table with a header row.
    Table,
    /// One line per node, its fields separated by `|`.
    List,
}

/// Lists the nodes of the cluster and what the answering node observed of
/// them.
pub struct GetClusterMembersCmd {
    output: GetClusterMembersOutput,
    rows: ListRows,
}

impl GetClusterMembersCmd {
    /// Creates the command that prints `rows` in the `output` format.
    #[must_use]
    pub const fn new(output: GetClusterMembersOutput, rows: ListRows) -> Self {
        Self { output, rows }
    }
}

#[async_trait]
impl CliCommand for GetClusterMembersCmd {
    fn explain(&self) -> String {
        let mode = match self.output {
            GetClusterMembersOutput::Table => "table",
            GetClusterMembersOutput::List => "list",
        };
        format!("get cluster members in {mode} mode")
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let first_reply: &OnceLock<ClusterMembers> = &OnceLock::new();
        let (members, next) = self
            .rows
            .read(|query| async move {
                let mut reply = client.get_cluster_members_page(&query.page).await?;
                let page = mem::replace(
                    &mut reply.members,
                    Page {
                        items: Vec::new(),
                        next: None,
                    },
                );
                let _: &ClusterMembers = first_reply.get_or_init(|| reply);
                Ok(page)
            })
            .await
            .with_context(|| String::from("Problem getting cluster members"))?;

        if let Some(reply) = first_reply.get() {
            let observation = &reply.observation;
            event!(target: PRINT_TARGET, Level::INFO,
                "Revision: {}, observed by node {} ({}) in metadata view {}, active operation: {}",
                reply.revision,
                observation.observer,
                observation.observer_role,
                observation.metadata_view,
                reply
                    .active_operation
                    .map_or_else(|| "none".to_owned(), |operation_id| operation_id.to_string())
            );
        }
        match self.output {
            GetClusterMembersOutput::Table => {
                let mut table = Table::new();
                let _: &mut Table = table.set_header(vec![
                    "Node ID",
                    "Name",
                    "IP",
                    "Replica",
                    "Intent",
                    "Committed",
                    "Reachability",
                    "Ready",
                    "Answer age",
                ]);
                for member in &members {
                    let _: &mut Table = table.add_row(vec![
                        member.node_id.to_string(),
                        member.endpoint.name.clone(),
                        member.endpoint.ip.clone(),
                        member.endpoint.replica.to_string(),
                        member.intent.to_string(),
                        member.committed_role.to_string(),
                        member.observation.reachability.to_string(),
                        member.observation.ready.to_string(),
                        member
                            .observation
                            .answer_age
                            .map_or_else(|| "none".to_owned(), |age| age.as_human_time_string()),
                    ]);
                }
                event!(target: PRINT_TARGET, Level::INFO, "{table}");
            }
            GetClusterMembersOutput::List => {
                for member in &members {
                    event!(target: PRINT_TARGET, Level::INFO,
                        "{}|{}|{}|{}|{}|{}|{}|{}",
                        member.node_id,
                        member.endpoint.name,
                        member.endpoint.ip,
                        member.endpoint.replica,
                        member.intent,
                        member.committed_role,
                        member.observation.reachability,
                        member.observation.ready
                    );
                }
            }
        }
        print_next(next);
        Ok(())
    }
}
