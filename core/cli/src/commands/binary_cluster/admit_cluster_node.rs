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

use super::{cluster_revision, print_result};
use crate::commands::cli_command::CliCommand;
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::{
    AdmitClusterNode, Client, ClusterNodeEndpoint, ClusterNodeId, ClusterOperationSelector,
    ClusterRequestId, IggyDuration, IggyTimestamp, JoinGrantSecret, MAX_ADMISSION_TTL_US,
    PageQuery,
};

/// Environment variable a retry reads the join secret from when `--secret` is absent.
pub const JOIN_SECRET_ENV: &str = "IGGY_CLUSTER_JOIN_SECRET";

const CLOCK_SKEW_MARGIN_US: u64 = 60 * 1_000_000;

/// The request id, secret and expiry of a first attempt, to repeat it.
pub struct AdmissionRetry {
    /// Request id of the first attempt.
    pub request_id: ClusterRequestId,
    /// Join secret that the first attempt minted.
    pub secret: JoinGrantSecret,
    /// Expiry of the grant of the first attempt, in microseconds since the Unix epoch.
    pub expires_at: u64,
}

/// Admits a node absent from the static roster as a nonvoting learner.
///
/// Prints the join secret, the request id and the expiry before it sends
/// the request, so a lost request can be repeated.
pub struct AdmitClusterNodeCmd {
    endpoint: ClusterNodeEndpoint,
    slot: Option<u8>,
    rack: Option<String>,
    ttl: IggyDuration,
    retry: Option<AdmissionRetry>,
    quiet_mode: bool,
}

impl AdmitClusterNodeCmd {
    /// Creates the command for the node at `endpoint`.
    ///
    /// `slot` is the slot of the node, the lowest free one when `None`, `rack`
    /// its failure domain and `ttl` how long the grant stays valid. `retry`
    /// repeats an earlier attempt. With `quiet_mode` the result is printed
    /// with `println!` and not through tracing.
    #[must_use]
    pub const fn new(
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
                retry.request_id,
                retry.secret.clone(),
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
        let members = cluster_revision(client).await?;
        let admission = AdmitClusterNode {
            request_id,
            expected_revision: members.revision,
            requested_slot: self.slot.map(ClusterNodeId::try_from).transpose()?,
            endpoint: self.endpoint.clone(),
            rack: self.rack.clone(),
            grant_verifier: secret.verifier(members.cluster_id),
            expires_at,
        };
        if self.retry.is_none() {
            println!("Join secret: {}", secret.expose_hex());
        }
        print_result(
            self.quiet_mode,
            format_args!(
                "Repeat a lost request with --request-id {request_id} --expires-at {} and the printed join secret in --secret or {JOIN_SECRET_ENV}",
                expires_at.as_micros()
            ),
        );
        let committed = client
            .admit_cluster_node(&admission)
            .await
            .with_context(|| format!("Problem admitting cluster node: {}", self.endpoint.name))?;

        if !committed.existing {
            print_result(
                self.quiet_mode,
                format_args!(
                    "Node {} admitted in slot {} by operation {}",
                    self.endpoint.name, committed.node_id, committed.operation_id
                ),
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
        print_result(
            self.quiet_mode,
            format_args!(
                "Node {} admitted in slot {} by operation {} before, now {}",
                self.endpoint.name, committed.node_id, committed.operation_id, operation.state
            ),
        );
        Ok(())
    }
}
