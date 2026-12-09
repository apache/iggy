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
    Client, ClusterMutation, ClusterNodeId, ClusterRequestId, EvacuateClusterNode,
    MaintainClusterNode, MoveClusterPartition, PromoteMetadataVoters, RedistributeClusterNodes,
    RemoveMetadataVoter, ReplaceClusterNode,
};
use tracing::{Level, event};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterPlacement {
    Move {
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        target_nodes: Vec<ClusterNodeId>,
        primary_node: ClusterNodeId,
    },
    Evacuate(ClusterNodeId),
    Redistribute(Vec<ClusterNodeId>),
    Replace {
        node_id: ClusterNodeId,
        spare_node_id: ClusterNodeId,
    },
    Maintain(ClusterNodeId),
    PromoteVoters {
        nodes: Vec<ClusterNodeId>,
        primary_node: ClusterNodeId,
    },
    RemoveVoter {
        node: ClusterNodeId,
        primary_node: ClusterNodeId,
    },
}

pub struct PlaceClusterPartitionsCmd {
    placement: ClusterPlacement,
    request_id: Option<ClusterRequestId>,
    quiet_mode: bool,
}

impl PlaceClusterPartitionsCmd {
    pub fn new(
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
        }
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let request_id = match self.request_id {
            Some(id) => id,
            None => ClusterRequestId::generate()?,
        };
        let expected_revision = cluster_revision(client).await?.revision;
        print_result(
            self.quiet_mode,
            format_args!("Repeat a lost request with --request-id {request_id}"),
        );
        let committed: ClusterMutation = match self.placement.clone() {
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
        .with_context(|| format!("Problem starting to {}", self.explain()))?;

        event!(target: PRINT_TARGET, Level::INFO,
            "Cluster operation {} started for node {} at revision {}{}",
            committed.operation_id,
            committed.node_id,
            committed.revision,
            if committed.existing { ", started before" } else { "" }
        );
        Ok(())
    }
}
