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

use super::place_cluster_partitions::print_mutation;
use super::{cluster_revision, print_result};
use crate::commands::cli_command::{CliCommand, print_json};
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::{
    AttestMigration, BeginMigration, Client, ClusterMutation, ClusterNodeId, ClusterRequestId,
    ClusterUid, DecideMigration, IggyError, MigrationDecision, MigrationDigest, MigrationId,
    MigrationSignature, SealMigration,
};

/// One step of a migration export requested by the operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterMigrationStep {
    /// Freeze the catalog and start exporting to the target cluster.
    Begin {
        /// Public verification key pinned at capture.
        verifier: MigrationDigest,
        /// The destination cluster.
        target_cluster: ClusterUid,
        /// Attempt number, above every finished attempt.
        generation: u64,
        /// Identity of the migration, generated when absent.
        migration_id: Option<MigrationId>,
    },
    /// Seal every partition of an export.
    Seal {
        /// Id of the export operation.
        operation_id: u64,
        /// Absolute write-pause deadline in Unix microseconds.
        deadline_us: Option<u64>,
    },
    /// Grant or abort an export.
    Decide {
        /// Proof of preparation for this grant.
        proof: Option<MigrationSignature>,
        /// Id of the export operation.
        operation_id: u64,
        /// Grant or abort.
        decision: MigrationDecision,
    },
}

/// Submit one export step, reusing an earlier request id and revision on retry.
pub struct MigrateClusterCmd {
    step: ClusterMigrationStep,
    request_id: Option<ClusterRequestId>,
    expected_revision: Option<u64>,
    quiet_mode: bool,
}

impl MigrateClusterCmd {
    /// Build a command, reusing a request id and revision when retrying.
    #[must_use]
    pub const fn new(
        step: ClusterMigrationStep,
        request_id: Option<ClusterRequestId>,
        expected_revision: Option<u64>,
        quiet_mode: bool,
    ) -> Self {
        Self {
            step,
            request_id,
            expected_revision,
            quiet_mode,
        }
    }

    async fn submit(
        &self,
        client: &dyn Client,
        request_id: ClusterRequestId,
        expected_revision: u64,
        migration_id: Option<MigrationId>,
    ) -> Result<ClusterMutation, IggyError> {
        match self.step {
            ClusterMigrationStep::Begin {
                target_cluster,
                verifier,
                generation,
                ..
            } => {
                client
                    .begin_migration(&BeginMigration {
                        verifier: Some(verifier),
                        request_id,
                        expected_revision,
                        migration_id: migration_id.ok_or(IggyError::InvalidCommand)?,
                        generation,
                        target_cluster,
                    })
                    .await
            }
            ClusterMigrationStep::Seal {
                operation_id,
                deadline_us,
            } => {
                client
                    .seal_migration(&SealMigration {
                        deadline_us,
                        request_id,
                        expected_revision,
                        operation_id,
                    })
                    .await
            }
            ClusterMigrationStep::Decide {
                operation_id,
                decision,
                proof,
            } => {
                client
                    .decide_migration(&DecideMigration {
                        proof,
                        request_id,
                        expected_revision,
                        operation_id,
                        decision,
                    })
                    .await
            }
        }
    }
}

#[async_trait]
impl CliCommand for MigrateClusterCmd {
    fn explain(&self) -> String {
        match &self.step {
            ClusterMigrationStep::Begin { target_cluster, .. } => {
                format!("begin a migration to cluster {target_cluster}")
            }
            ClusterMigrationStep::Seal { operation_id, .. } => {
                format!("seal migration {operation_id}")
            }
            ClusterMigrationStep::Decide {
                operation_id,
                decision: MigrationDecision::Grant { .. },
                ..
            } => format!("grant migration {operation_id}"),
            ClusterMigrationStep::Decide {
                operation_id,
                decision: MigrationDecision::Abort,
                ..
            } => format!("abort migration {operation_id}"),
        }
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        if self.request_id.is_some()
            && matches!(
                self.step,
                ClusterMigrationStep::Begin {
                    migration_id: None,
                    ..
                }
            )
        {
            anyhow::bail!("begin with --request-id also requires --migration-id");
        }
        let request_id = match self.request_id {
            Some(id) => id,
            None => ClusterRequestId::generate()?,
        };
        let expected_revision = match self.expected_revision {
            Some(revision) => revision,
            None => cluster_revision(client).await?.revision,
        };
        let migration_id = match self.step {
            ClusterMigrationStep::Begin { migration_id, .. } => {
                Some(migration_id.map_or_else(MigrationId::generate, Ok)?)
            }
            ClusterMigrationStep::Seal { .. } | ClusterMigrationStep::Decide { .. } => None,
        };
        match migration_id {
            Some(migration_id) => print_result(
                self.quiet_mode,
                format_args!(
                    "Repeat a lost request with --request-id {request_id} --expected-revision {expected_revision} --migration-id {migration_id}"
                ),
            ),
            None => print_result(
                self.quiet_mode,
                format_args!(
                    "Repeat a lost request with --request-id {request_id} --expected-revision {expected_revision}"
                ),
            ),
        }
        let committed = self
            .submit(client, request_id, expected_revision, migration_id)
            .await
            .with_context(|| format!("Problem trying to {}", self.explain()))?;

        print_mutation(&committed);
        Ok(())
    }
}

/// Ask one node for its keyed attestation of an export decision.
pub struct AttestClusterMigrationCmd {
    node_id: ClusterNodeId,
    request: AttestMigration,
}

impl AttestClusterMigrationCmd {
    /// Build a command for one node, one export and one fresh challenge.
    #[must_use]
    pub const fn new(node_id: ClusterNodeId, request: AttestMigration) -> Self {
        Self { node_id, request }
    }
}

#[async_trait]
impl CliCommand for AttestClusterMigrationCmd {
    fn stdout_is_data(&self) -> bool {
        true
    }

    fn explain(&self) -> String {
        format!(
            "attest migration {} on node {}",
            self.request.operation_id, self.node_id
        )
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let attestation = client
            .attest_migration(self.node_id, &self.request)
            .await
            .with_context(|| format!("Problem trying to {}", self.explain()))?;
        print_json(&attestation)
    }
}
