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
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::{
    ActivateRelease, Client, ClusterMutation, ClusterNodeId, ClusterRequestId, EvacuateClusterNode,
    IggyError, MaintainClusterNode, MoveClusterPartition, PromoteMetadataVoters,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode,
};
use tracing::{Level, event};

#[derive(Debug, Clone, PartialEq, Eq)]
/// Change to the partition placement or metadata voter set requested by the operator.
pub enum ClusterPlacement {
    /// Move one partition to an ordered voter set.
    Move {
        /// Stream containing the partition.
        stream_id: u32,
        /// Topic containing the partition.
        topic_id: u32,
        /// Partition whose replicas move.
        partition_id: u32,
        /// Target voters in member order.
        target_nodes: Vec<ClusterNodeId>,
        /// Voter that leads the target configuration first.
        primary_node: ClusterNodeId,
    },
    /// Move every partition copy off a node before retiring it.
    Evacuate(ClusterNodeId),
    /// Spread partition copies onto the named nodes.
    Redistribute(Vec<ClusterNodeId>),
    /// Replace a node with a spare while preserving member positions.
    Replace {
        /// Node whose copies are to be moved.
        node_id: ClusterNodeId,
        /// Spare node receiving the copies.
        spare_node_id: ClusterNodeId,
    },
    /// Open a maintenance window for a node.
    Maintain(ClusterNodeId),
    /// Add bound learners to the metadata voters.
    PromoteVoters {
        /// Learners in the order they will join the voters.
        nodes: Vec<ClusterNodeId>,
        /// Voter that leads the target configuration first.
        primary_node: ClusterNodeId,
    },
    /// Remove one member from the metadata voter set.
    RemoveVoter {
        /// Voter being removed.
        node: ClusterNodeId,
        /// Voter that leads the target configuration first.
        primary_node: ClusterNodeId,
    },
    /// Activate a release behavior level using the caller's original revision.
    ActivateRelease {
        /// Level currently selected by the cluster.
        source_level: u32,
        /// Level to activate for the frozen groups.
        target_level: u32,
        /// Revision from the caller's original attempt.
        expected_revision: u64,
    },
}

/// Start a placement operation using the current membership revision.
pub struct PlaceClusterPartitionsCmd {
    placement: ClusterPlacement,
    request_id: Option<ClusterRequestId>,
    quiet_mode: bool,
}

impl PlaceClusterPartitionsCmd {
    /// Build a command, reusing a request id when retrying a previous operation.
    #[must_use]
    pub const fn new(
        placement: ClusterPlacement,
        request_id: Option<ClusterRequestId>,
        quiet_mode: bool,
    ) -> Self {
        Self {
            placement,
            request_id,
            quiet_mode,
        }
    }

    async fn submit(
        &self,
        client: &dyn Client,
        request_id: ClusterRequestId,
        expected_revision: u64,
    ) -> Result<ClusterMutation, IggyError> {
        match self.placement.clone() {
            ClusterPlacement::Move {
                stream_id,
                topic_id,
                partition_id,
                target_nodes,
                primary_node,
            } => {
                client
                    .move_cluster_partition(&MoveClusterPartition {
                        request_id,
                        expected_revision,
                        stream_id,
                        topic_id,
                        partition_id,
                        target_nodes,
                        primary_node,
                    })
                    .await
            }
            ClusterPlacement::Evacuate(node_id) => {
                client
                    .evacuate_cluster_node(&EvacuateClusterNode {
                        request_id,
                        expected_revision,
                        node_id,
                    })
                    .await
            }
            ClusterPlacement::Redistribute(node_ids) => {
                client
                    .redistribute_cluster_nodes(&RedistributeClusterNodes {
                        request_id,
                        expected_revision,
                        node_ids,
                    })
                    .await
            }
            ClusterPlacement::Replace {
                node_id,
                spare_node_id,
            } => {
                client
                    .replace_cluster_node(&ReplaceClusterNode {
                        request_id,
                        expected_revision,
                        node_id,
                        spare_node_id,
                    })
                    .await
            }
            ClusterPlacement::Maintain(node_id) => {
                client
                    .maintain_cluster_node(&MaintainClusterNode {
                        request_id,
                        expected_revision,
                        node_id,
                    })
                    .await
            }
            ClusterPlacement::PromoteVoters {
                nodes,
                primary_node,
            } => {
                client
                    .promote_metadata_voters(&PromoteMetadataVoters {
                        request_id,
                        expected_revision,
                        nodes,
                        primary_node,
                    })
                    .await
            }
            ClusterPlacement::ActivateRelease {
                source_level,
                target_level,
                ..
            } => {
                client
                    .activate_release(&ActivateRelease {
                        request_id,
                        expected_revision,
                        source_level,
                        target_level,
                    })
                    .await
            }
            ClusterPlacement::RemoveVoter { node, primary_node } => {
                client
                    .remove_metadata_voter(&RemoveMetadataVoter {
                        request_id,
                        expected_revision,
                        node,
                        primary_node,
                    })
                    .await
            }
        }
    }
}

#[async_trait]
impl CliCommand for PlaceClusterPartitionsCmd {
    fn explain(&self) -> String {
        match &self.placement {
            ClusterPlacement::Move {
                stream_id,
                topic_id,
                partition_id,
                ..
            } => format!("move cluster partition: {stream_id}/{topic_id}/{partition_id}"),
            ClusterPlacement::Evacuate(node_id) => format!("evacuate cluster node: {node_id}"),
            ClusterPlacement::Redistribute(node_ids) => {
                format!("redistribute onto cluster nodes: {node_ids:?}")
            }
            ClusterPlacement::Replace {
                node_id,
                spare_node_id,
            } => format!("replace cluster node {node_id} with {spare_node_id}"),
            ClusterPlacement::Maintain(node_id) => format!("maintain cluster node: {node_id}"),
            ClusterPlacement::PromoteVoters { nodes, .. } => {
                format!("promote metadata voters: {nodes:?}")
            }
            ClusterPlacement::RemoveVoter { node, .. } => {
                format!("remove metadata voter: {node}")
            }
            ClusterPlacement::ActivateRelease {
                source_level,
                target_level,
                ..
            } => {
                format!("activate release behavior {source_level} to {target_level}")
            }
        }
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let request_id = match self.request_id {
            Some(id) => id,
            None => ClusterRequestId::generate()?,
        };
        let expected_revision = if let ClusterPlacement::ActivateRelease {
            expected_revision, ..
        } = self.placement
        {
            print_result(
                self.quiet_mode,
                format_args!(
                    "Repeat a lost request with --request-id {request_id} --expected-revision {expected_revision}"
                ),
            );
            expected_revision
        } else {
            print_result(
                self.quiet_mode,
                format_args!("Repeat a lost request with --request-id {request_id}"),
            );
            cluster_revision(client).await?.revision
        };
        let committed = self
            .submit(client, request_id, expected_revision)
            .await
            .with_context(|| format!("Problem starting to {}", self.explain()))?;

        print_mutation(&committed);
        Ok(())
    }
}

pub(super) fn print_mutation(committed: &ClusterMutation) {
    event!(target: PRINT_TARGET, Level::INFO,
        "Cluster operation {} started for node {} at revision {}{}",
        committed.operation_id,
        committed.node_id,
        committed.revision,
        if committed.existing { ", started before" } else { "" }
    );
}
