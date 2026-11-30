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
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::{
    AdmitClusterNode, Client, ClusterNodeEndpoint, ClusterNodeId, ClusterOperationSelector,
    ClusterRequestId, IggyDuration, IggyTimestamp, JoinGrantSecret, MAX_ADMISSION_TTL_US,
    PageQuery,
};
use std::str::FromStr;
use tracing::{Level, event};

const CLOCK_SKEW_MARGIN_US: u64 = 60 * 1_000_000;

/// The request id, secret and expiry of a first attempt, to repeat it.
pub struct AdmissionRetry {
    pub request_id: String,
    pub secret: String,
    pub expires_at: u64,
}

pub struct AdmitClusterNodeCmd {
    endpoint: ClusterNodeEndpoint,
    slot: Option<u8>,
    rack: Option<String>,
    ttl: IggyDuration,
    retry: Option<AdmissionRetry>,
    quiet_mode: bool,
}

impl AdmitClusterNodeCmd {
    pub fn new(
        endpoint: ClusterNodeEndpoint,
        slot: Option<u8>,
        rack: Option<String>,
        ttl: IggyDuration,
        retry: Option<AdmissionRetry>,
        quiet_mode: bool,
    ) -> Self {
        Self {
            endpoint,
            slot,
            rack,
            ttl,
            retry,
            quiet_mode,
        }
    }
}

#[async_trait]
impl CliCommand for AdmitClusterNodeCmd {
    fn explain(&self) -> String {
        format!(
            "admit cluster node: {} at {} port {}",
            self.endpoint.name, self.endpoint.ip, self.endpoint.replica
        )
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let (request_id, secret, expires_at) = match &self.retry {
            Some(retry) => (
                ClusterRequestId::from_str(&retry.request_id)
                    .with_context(|| String::from("Problem parsing the request id"))?,
                JoinGrantSecret::from_str(&retry.secret)
                    .with_context(|| String::from("Problem parsing the join secret"))?,
                IggyTimestamp::from(retry.expires_at),
            ),
            None => (
                ClusterRequestId::generate()?,
                JoinGrantSecret::generate()?,
                IggyTimestamp::from(
                    IggyTimestamp::now().as_micros().saturating_add(
                        self.ttl
                            .as_micros()
                            .min(MAX_ADMISSION_TTL_US - CLOCK_SKEW_MARGIN_US),
                    ),
                ),
            ),
        };
        let members = client
            .get_cluster_members_page(&PageQuery {
                limit: 1,
                ..PageQuery::default()
            })
            .await
            .with_context(|| String::from("Problem reading the cluster revision"))?;
        let admission = AdmitClusterNode {
            request_id,
            expected_revision: members.revision,
            requested_slot: self.slot.map(ClusterNodeId::try_from).transpose()?,
            endpoint: self.endpoint.clone(),
            rack: self.rack.clone(),
            grant_verifier: secret.verifier(members.cluster_id),
            expires_at,
        };
        let secret_line = format!("Join secret: {}", secret.expose_hex());
        let retry_line = format!(
            "Repeat a lost request with --request-id {request_id} --secret <join secret> --expires-at {}",
            expires_at.as_micros()
        );
        // Quiet mode turns the print target off, and the secret exists nowhere else.
        if self.quiet_mode {
            println!("{secret_line}\n{retry_line}");
        } else {
            event!(target: PRINT_TARGET, Level::INFO, "{secret_line}");
            event!(target: PRINT_TARGET, Level::INFO, "{retry_line}");
        }
        let committed = client
            .admit_cluster_node(&admission)
            .await
            .with_context(|| format!("Problem admitting cluster node: {}", self.endpoint.name))?;

        if !committed.existing {
            event!(target: PRINT_TARGET, Level::INFO,
                "Node {} admitted in slot {} by operation {}",
                self.endpoint.name,
                committed.node_id,
                committed.operation_id
            );
            return Ok(());
        }
        // A repeat is answered from the request record, whatever became of the operation since.
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(committed.operation_id),
                &PageQuery {
                    limit: 1,
                    ..PageQuery::default()
                },
            )
            .await
            .with_context(|| {
                format!(
                    "Problem reading cluster operation: {}",
                    committed.operation_id
                )
            })?;
        event!(target: PRINT_TARGET, Level::INFO,
            "Node {} admitted in slot {} by operation {} before, now {}",
            self.endpoint.name,
            committed.node_id,
            committed.operation_id,
            operation.state
        );
        Ok(())
    }
}
