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
use iggy_common::{Client, ClusterOperation, ClusterOperationSelector, ClusterRequestId, Page};
use std::mem;
use std::str::FromStr;
use std::sync::OnceLock;
use tracing::{Level, event};

pub struct GetClusterOperationCmd {
    operation_id: Option<u64>,
    request_id: Option<String>,
    rows: ListRows,
}

impl GetClusterOperationCmd {
    pub fn new(operation_id: Option<u64>, request_id: Option<String>, rows: ListRows) -> Self {
        Self {
            operation_id,
            request_id,
            rows,
        }
    }
}

#[async_trait]
impl CliCommand for GetClusterOperationCmd {
    fn explain(&self) -> String {
        match (self.operation_id, &self.request_id) {
            (Some(operation_id), _) => format!("get cluster operation: {operation_id}"),
            (None, Some(request_id)) => format!("get cluster operation of request: {request_id}"),
            (None, None) => "get the active cluster operation".to_owned(),
        }
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let selector = match (self.operation_id, &self.request_id) {
            (Some(operation_id), _) => ClusterOperationSelector::Operation(operation_id),
            (None, Some(request_id)) => ClusterOperationSelector::Request(
                ClusterRequestId::from_str(request_id)
                    .with_context(|| String::from("Problem parsing the request id"))?,
            ),
            (None, None) => ClusterOperationSelector::Active,
        };
        let first_reply: &OnceLock<ClusterOperation> = &OnceLock::new();
        let (groups, next) = self
            .rows
            .read(|query| async move {
                // The active operation can end mid-read, so later pages name the first one.
                let selector = match first_reply.get() {
                    Some(operation) => ClusterOperationSelector::Operation(operation.operation_id),
                    None => selector,
                };
                let mut reply = client.get_cluster_operation(selector, &query.page).await?;
                let page = mem::replace(
                    &mut reply.groups,
                    Page {
                        items: Vec::new(),
                        next: None,
                    },
                );
                first_reply.get_or_init(|| reply);
                Ok(page)
            })
            .await
            .with_context(|| String::from("Problem getting the cluster operation"))?;

        if let Some(operation) = first_reply.get() {
            event!(target: PRINT_TARGET, Level::INFO,
                "Operation {} ({}) of node {}: {}, blocked by: {}, revision: {}, expires at: {}, request id: {}",
                operation.operation_id,
                operation.kind,
                operation.node_id,
                operation.state,
                operation.blocker,
                operation.revision,
                operation.expires_at,
                operation.request_id
            );
        }
        for group in &groups {
            event!(target: PRINT_TARGET, Level::INFO,
                "Group {}: created revision {}, view {}, commit {}, age {}{}",
                group.namespace,
                group.created_revision,
                group.view,
                group.commit,
                group.age.as_human_time_string(),
                if group.stale { ", stale" } else { "" }
            );
        }
        print_next(next);
        Ok(())
    }
}
