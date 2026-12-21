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
use iggy_common::{
    Client, ClusterActivationBlockerReason, ClusterNodeStop, ClusterOperation,
    ClusterOperationSelector, ClusterOperationState, ClusterRequestId, Page,
};
use std::mem;
use std::sync::OnceLock;
use tracing::{Level, event};

/// Prints one cluster operation and its partition groups.
pub struct GetClusterOperationCmd {
    operation_id: Option<u64>,
    request_id: Option<ClusterRequestId>,
    rows: ListRows,
}

impl GetClusterOperationCmd {
    /// Creates the command for the operation `operation_id`, else for the one
    /// that `request_id` started, else for the operation in progress. `rows`
    /// pages the partition groups.
    #[must_use]
    pub const fn new(
        operation_id: Option<u64>,
        request_id: Option<ClusterRequestId>,
        rows: ListRows,
    ) -> Self {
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
            (None, Some(request_id)) => ClusterOperationSelector::Request(*request_id),
            (None, None) => ClusterOperationSelector::Active,
        };
        let first_reply: &OnceLock<ClusterOperation> = &OnceLock::new();
        let (groups, next) = self
            .rows
            .read(|query| async move {
                // The active operation can end mid-read, so later pages name the first one.
                let selector = first_reply.get().map_or(selector, |operation| {
                    ClusterOperationSelector::Operation(operation.operation_id)
                });
                let mut reply = client.get_cluster_operation(selector, &query.page).await?;
                let page = mem::replace(
                    &mut reply.groups,
                    Page {
                        items: Vec::new(),
                        next: None,
                    },
                );
                let _: &ClusterOperation = first_reply.get_or_init(|| reply);
                Ok(page)
            })
            .await
            .with_context(|| String::from("Problem getting the cluster operation"))?;

        if let Some(operation) = first_reply.get() {
            print_operation(operation);
        }
        for group in &groups {
            if let Some(activation) = group.activation {
                event!(target: PRINT_TARGET, Level::INFO,
                    "Group {}: created revision {}, barrier op {}, {}",
                    group.namespace,
                    group.created_revision,
                    activation.barrier_op,
                    if activation.crossed { "crossed" } else { "awaiting durable crossing" }
                );
                continue;
            }
            event!(target: PRINT_TARGET, Level::INFO,
                "Group {}: created revision {}, view {}, commit {}, age {}{}",
                group.namespace,
                group.created_revision,
                group.view,
                group.commit,
                group.age.as_human_time_string(),
                if group.stale { ", stale" } else { "" }
            );
            if let Some(movement) = &group.movement {
                event!(target: PRINT_TARGET, Level::INFO,
                    "  Move {} {}: target epoch {}, nodes {:?}, primary {:?}, cut op {}, confirm op {}, witnesses {} of {} needed {:?}, missing {:?}, released {:?}",
                    movement.operation_id,
                    movement.phase,
                    movement.target_epoch,
                    movement.target_nodes,
                    movement.primary_node,
                    movement.cut_op,
                    movement.confirm_op,
                    movement.witnesses_present.len(),
                    movement.witnesses_needed,
                    movement.witnesses_present,
                    movement.missing_nodes,
                    movement.released_nodes
                );
                if let Some(blocker) = &movement.store_blocker {
                    event!(target: PRINT_TARGET, Level::INFO,
                        "  Store check on node {}: {:?}",
                        blocker.node, blocker.reason
                    );
                }
            }
        }
        print_next(next);
        Ok(())
    }
}

fn print_operation(operation: &ClusterOperation) {
    print_summary(operation);
    if let Some(placement) = &operation.placement {
        event!(target: PRINT_TARGET, Level::INFO,
            "Placement {}: operation revision {}, groups remaining {}, moves in flight {}, started {}, completed {}, abandoned {}, last progress op {}, blocked group {:?}, blocked node {:?}, awaiting voters {:?}, choices {:?}, cancellable {}",
            placement.phase,
            placement.operation_revision,
            placement.groups_remaining,
            placement.moves_in_flight,
            placement.moves_started,
            placement.moves_completed,
            placement.moves_abandoned,
            placement.last_progress_op,
            placement.blocked_group,
            placement.blocked_node,
            placement.awaiting_voters,
            placement.choices,
            placement.cancellable
        );
        match placement.stop {
            Some(ClusterNodeStop::Removed {
                node_id,
                incarnation,
                decided_op,
            }) => {
                event!(target: PRINT_TARGET, Level::INFO,
                    "Node {node_id} was removed at op {decided_op}, its disk {incarnation} may go"
                );
            }
            Some(ClusterNodeStop::Assessed {
                node_id,
                safe,
                primaries,
                revision,
            }) => {
                event!(target: PRINT_TARGET, Level::INFO,
                    "Node {node_id} {} stop now: assessed at revision {revision}, leads {primaries} partitions, read again before stopping it",
                    if safe { "may" } else { "may not" }
                );
            }
            None => {}
        }
    }
    if let Some(metadata) = &operation.metadata {
        event!(target: PRINT_TARGET, Level::INFO,
            "Metadata voters {}: {:?} to {:?} at epoch {}, primary {}, staged {:?}, cut op {}, confirm op {}",
            metadata.phase,
            metadata.source_voters,
            metadata.target_voters,
            metadata.target_epoch,
            metadata.primary_node,
            metadata.staged_nodes,
            metadata.cut_op,
            metadata.confirm_op
        );
        if let Some(quorum) = &metadata.quorum {
            event!(target: PRINT_TARGET, Level::INFO,
                "Metadata target quorum requires {} live voters, missing voters {:?}",
                quorum.required_voters,
                quorum.missing_voters
            );
        }
    }
    if let Some(activation) = &operation.activation {
        event!(target: PRINT_TARGET, Level::INFO,
            "Release activation {} to {}, groups crossed {} of {}, cancellable {}",
            activation.source_level,
            activation.target_level,
            activation.groups_crossed,
            activation.groups_total,
            operation.state == ClusterOperationState::Pending,
        );
        event!(target: PRINT_TARGET, Level::INFO,
            "Activation history uses {} entries and at most {} bytes, reserves {} entries and {} bytes, and has {} entries and {} bytes available",
            activation.used_entries, activation.used_bytes,
            activation.reserved_entries, activation.reserved_bytes,
            activation.remaining_entries, activation.remaining_bytes,
        );
        if let Some(blocker) = &activation.blocker {
            let reason = match blocker.reason {
                ClusterActivationBlockerReason::Readiness => "authenticated readiness",
                ClusterActivationBlockerReason::DurableCrossing => "a durable crossing",
            };
            event!(target: PRINT_TARGET, Level::INFO,
                "Waiting for {reason} from node {} disk {} for group {} incarnation {} at epoch {}",
                blocker.node_id, blocker.storage_incarnation, blocker.namespace,
                blocker.incarnation, blocker.configuration_epoch,
            );
        }
    }
}

fn print_summary(operation: &ClusterOperation) {
    if operation.activation.is_some() || operation.migration.is_some() {
        event!(target: PRINT_TARGET, Level::INFO,
            "Operation {} ({}), {}, revision {}, request id {}",
            operation.operation_id, operation.kind, operation.state, operation.revision, operation.request_id,
        );
    } else {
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
    if let Some(migration) = &operation.migration {
        event!(target: PRINT_TARGET, Level::INFO,
            "Migration {}, generation {}, peer {}, phase {}, catalog revision {}",
            migration.migration_id, migration.generation, migration.peer_cluster,
            migration.phase, migration.catalog_revision
        );
        event!(target: PRINT_TARGET, Level::INFO,
            "Groups sealed {} of {}, unsealed {}, receipts {} of {}",
            migration.groups_sealed, migration.groups_total, migration.groups_unsealed,
            migration.receipts_present, migration.receipts_total
        );
        event!(target: PRINT_TARGET, Level::INFO,
            "Manifest {}, target root {}, evidence {}",
            migration.manifest, migration.target_root, migration.evidence
        );
        if let Some(decision) = migration.decision {
            event!(target: PRINT_TARGET, Level::INFO,
                "Decision {} at op {}, checksum {:032x}, digest {}",
                if decision.grant { "grant" } else { "abort" },
                decision.op, decision.checksum, decision.digest
            );
        }
        if let Some(blocker) = migration.blocker {
            event!(target: PRINT_TARGET, Level::INFO,
                "Waiting for {:?} receipt from node {} on disk {}, group {}, incarnation {}, configuration epoch {}",
                blocker.reason, blocker.node_id, blocker.storage_incarnation,
                blocker.namespace, blocker.incarnation, blocker.configuration_epoch
            );
        }
    }
}
