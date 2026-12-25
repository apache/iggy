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

use crate::placement_plan::PlacementContext;
use iggy_binary_protocol::primitives::cluster::{WireObserverRole, WireReachability};
use iggy_common::StorageIncarnation;

/// Which voters of a target metadata configuration answered a probe.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TargetVoters {
    /// Voters that can enter the target now.
    pub confirmed: u32,
    /// Restarted learners that answered, but count only once other target
    /// voters answer too.
    pub waiting: u32,
}

impl TargetVoters {
    /// Voters that can all enter the target now.
    #[must_use]
    pub const fn ready(confirmed: u32) -> Self {
        Self {
            confirmed,
            waiting: 0,
        }
    }
}

/// Result of a completed metadata target voter probe on shard 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataTargetProbe {
    /// Active metadata transition operation id when the probe ran, if any.
    pub operation_id: Option<u64>,
    /// Bitmask of target voters probed.
    pub target_mask: u32,
    /// Cluster membership revision when the probe completed.
    pub revision: u64,
    /// Metadata consensus view when the probe completed.
    pub view: u32,
    /// Target voters that answered.
    pub voters: TargetVoters,
}

/// What shard 0 of a node observes of the metadata group, for the membership
/// reads. Node local, never replicated, built on demand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterEvidence {
    /// The cluster id of the metadata group, 0 on a node without consensus.
    pub cluster_id: u128,
    /// The node that observed.
    pub observer: u8,
    /// The role of the observer in the metadata group, as it sees it.
    pub observer_role: WireObserverRole,
    /// The metadata view the observation belongs to.
    pub metadata_view: u32,
    /// The epoch of the metadata group configuration.
    pub configuration_epoch: u64,
    /// One entry per node the observer has evidence of. Only the primary
    /// observes its peers. Any other observer lists only itself, and a node
    /// without consensus lists none.
    pub nodes: Vec<NodeEvidence>,
    /// Activation generation, node slot and disk whose readiness is outstanding.
    pub activation_readiness_blocker: Option<(u64, u8, StorageIncarnation)>,
    /// Placement data from the shard that owns metadata consensus.
    pub placement: Option<Box<PlacementContext>>,
    /// Last completed probe of each metadata target on shard 0.
    pub metadata_target_probes: Vec<MetadataTargetProbe>,
}

/// What the observer saw of one node in `metadata_view`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeEvidence {
    /// The node this evidence is about.
    pub node: u8,
    /// Whether the observer reaches the node: reachable only on fresh
    /// evidence of the observed view, unknown on stale or missing evidence.
    pub reachability: WireReachability,
    /// Whether the node reported itself ready and the observer reaches it.
    /// Always false in the entry that an observer without peer observations
    /// lists for itself.
    pub ready: bool,
    /// `NO_ANSWER_AGE` without an answer in the observed view.
    pub answer_age_us: u64,
}

impl ClusterEvidence {
    /// The evidence of `node`, `None` when the observer has none.
    #[must_use]
    pub fn node(&self, node: u8) -> Option<&NodeEvidence> {
        self.nodes.iter().find(|evidence| evidence.node == node)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_evidence_listed_out_of_node_order_when_looking_up_a_node_should_find_its_own() {
        let seen = |node, reachability, answer_age_us| NodeEvidence {
            node,
            reachability,
            ready: true,
            answer_age_us,
        };
        let evidence = ClusterEvidence {
            cluster_id: 1,
            observer: 0,
            observer_role: WireObserverRole::Primary,
            metadata_view: 4,
            configuration_epoch: 0,
            nodes: vec![
                seen(2, WireReachability::Unknown, 900),
                seen(0, WireReachability::Reachable, 10),
            ],
            activation_readiness_blocker: None,
            placement: None,
            metadata_target_probes: Vec::new(),
        };

        assert_eq!(
            evidence.node(0),
            Some(&seen(0, WireReachability::Reachable, 10))
        );
        assert_eq!(
            evidence.node(2),
            Some(&seen(2, WireReachability::Unknown, 900))
        );
        assert_eq!(evidence.node(1), None, "no evidence of node 1");
    }
}
