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

use super::print_result;
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::{
    CancelClusterOperation, Client, ClusterOperationKind, ClusterOperationSelector,
    ClusterRequestId, PageQuery,
};
use tracing::{Level, event};

/// Cancels a pending admission and revokes its grant.
pub struct CancelClusterAdmissionCmd {
    operation_id: u64,
    request_id: Option<ClusterRequestId>,
    expected_revision: Option<u64>,
    quiet_mode: bool,
}

impl CancelClusterAdmissionCmd {
    /// Creates the command for the admission `operation_id`.
    ///
    /// `request_id` repeats an earlier attempt. Quiet mode prints only the retry hint to stdout.
    #[must_use]
    pub const fn new(
        operation_id: u64,
        request_id: Option<ClusterRequestId>,
        expected_revision: Option<u64>,
        quiet_mode: bool,
    ) -> Self {
        Self {
            operation_id,
            request_id,
            expected_revision,
            quiet_mode,
        }
    }
}

#[async_trait]
impl CliCommand for CancelClusterAdmissionCmd {
    fn explain(&self) -> String {
        format!("cancel cluster operation {}", self.operation_id)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let request_id = match self.request_id {
            Some(id) => id,
            None => ClusterRequestId::generate()?,
        };
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(self.operation_id),
                &PageQuery::default(),
            )
            .await
            .context("Read the cluster operation before cancelling it")?;
        let activation = operation.kind == ClusterOperationKind::ReleaseActivation;
        let expected_revision = match (self.expected_revision, self.request_id, activation) {
            (Some(revision), _, _) => revision,
            (None, Some(_), true) => anyhow::bail!(
                "Repeat an activation cancellation with its original --expected-revision"
            ),
            (None, _, _) => operation.revision,
        };
        if activation || self.expected_revision.is_some() {
            print_result(
                self.quiet_mode,
                format_args!(
                    "Repeat a lost request with --request-id {request_id} --expected-revision {expected_revision}"
                ),
            );
        } else {
            print_result(
                self.quiet_mode,
                format_args!("Repeat a lost request with --request-id {request_id}"),
            );
        }
        let committed = client
            .cancel_cluster_operation(&CancelClusterOperation {
                request_id,
                expected_revision,
                operation_id: self.operation_id,
            })
            .await
            .with_context(|| {
                format!("Problem cancelling cluster operation {}", self.operation_id)
            })?;

        let kind = if activation {
            "release activation"
        } else {
            "admission"
        };
        // A cancel of a placement whose voter change is open cancels that
        // change too, and the answer names the change.
        let named = if committed.operation_id == self.operation_id {
            String::new()
        } else {
            format!(" with metadata voter change {}", committed.operation_id)
        };
        event!(target: PRINT_TARGET, Level::INFO,
            "Cluster {kind} {} cancelled{named}{}",
            self.operation_id,
            if committed.existing { ", cancelled before" } else { "" }
        );
        Ok(())
    }
}
