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

use crate::Simulator;
use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;
use consensus::{BootstrapPhase, MetadataHandle};
use iggy_binary_protocol::primitives::cluster::{CLUSTER_NODE_SLOTS, WireNodeEndpoint};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireAdmitNode, WireClusterAction, WireMovePartition,
    WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Operation, RoutedRequestHeader, WireEncode, WireName};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{
    AdmissionState, ClusterState, MAX_CLUSTER_OPERATIONS, MovePhase, node_mask,
};
use metadata::stm::placement_operation::{PlacementKind, PlacementPhase};
pub use metadata::stm::result::ManageClusterResult as Outcome;
use rand::RngExt;
use rand::seq::{IndexedRandom, SliceRandom};
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::fmt::Debug;
pub type Input = Box<ManageClusterRequest>;

#[derive(Default)]
pub struct Roster {
    primary: Option<u8>,
    voters: Vec<u8>,
    learners: Vec<u8>,
    free: Vec<u8>,
    pending: Vec<u64>,
    copies: Vec<(IggyNamespace, Vec<u8>)>,
    revision: u64,
    now: u64,
    previous: Option<Input>,
    /// The metadata op each accepted request committed at, by request id.
    accepted_ops: BTreeMap<u128, u64>,
    /// What every accepted request must leave in the committed cluster state.
    expectations: BTreeMap<u128, Expectation>,
    /// Expectations checked against a committed state that applied them.
    verified: usize,
}

/// What an accepted cluster request must leave in the committed cluster
/// state, predicted from the request alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedChange {
    Admission {
        slot: u8,
    },
    Move {
        namespace: u64,
        target: Vec<u8>,
        primary: u8,
    },
    Promotion {
        nodes: Vec<u8>,
        primary: u8,
    },
    Removal {
        node: u8,
        primary: u8,
    },
    Evacuation {
        node: u8,
    },
    Redistribution {
        nodes: Vec<u8>,
    },
    Replacement {
        node: u8,
        spare: u8,
    },
    Maintenance {
        node: u8,
    },
    Cancel {
        operation_id: u64,
    },
}

/// A cluster action the workload never samples, so the model holds no
/// prediction for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnmodeledAction;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expectation {
    change: ExpectedChange,
    /// The metadata op the request committed at. A replica that applied less
    /// cannot show its effect yet.
    committed_op: u64,
}

impl Roster {
    pub fn accepted(&mut self, input: &Input, committed_op: u64) {
        self.previous = Some(input.clone());
        let _: Option<u64> = self.accepted_ops.insert(input.request_id, committed_op);
    }

    /// Record what the accepted request `request_id` must leave behind. A
    /// replayed request keeps its first prediction.
    pub(crate) fn expect(&mut self, request_id: u128, change: ExpectedChange) -> bool {
        let committed_op = self.accepted_ops.get(&request_id).copied().unwrap_or(0);
        let expectation = Expectation {
            change,
            committed_op,
        };
        if let Some(recorded) = self.expectations.get(&request_id) {
            assert_eq!(
                recorded.change, expectation.change,
                "request {request_id} accepted twice with different predictions"
            );
            false
        } else {
            let _: Option<Expectation> = self.expectations.insert(request_id, expectation);
            true
        }
    }

    /// Expectations checked so far against a state that applied them.
    #[cfg(test)]
    #[must_use]
    pub const fn verified(&self) -> usize {
        self.verified
    }

    /// Check every expectation the committed `cluster` applied, at metadata
    /// frontier `applied`, against what it holds.
    ///
    /// # Errors
    /// The first accepted request whose committed effect the state contradicts.
    pub fn verify(&mut self, cluster: &ClusterState, applied: u64) -> Result<(), String> {
        for (request_id, expectation) in &self.expectations {
            if expectation.committed_op > applied {
                continue;
            }
            expectation
                .change
                .holds(*request_id, cluster)
                .map_err(|reason| {
                    format!(
                        "accepted request {request_id} {:?} committed at op {}: {reason}",
                        expectation.change, expectation.committed_op
                    )
                })?;
            self.verified += 1;
        }
        Ok(())
    }

    /// Check the model against the committed state of the metadata primary.
    ///
    /// # Errors
    /// See [`Self::verify`].
    pub fn verify_at_primary(&mut self, sim: &Simulator) -> Result<(), String> {
        let Some(primary) = sim.metadata_leader() else {
            return Ok(());
        };
        let metadata = sim.replicas[usize::from(primary)].shards[0]
            .plane
            .metadata();
        let applied = metadata.applied_frontier().get();
        metadata
            .mux_stm
            .streams()
            .read(|state| self.verify(&state.cluster, applied))
    }

    /// # Errors
    /// See [`Self::verify`].
    pub fn observe(&mut self, sim: &Simulator, namespaces: &[IggyNamespace]) -> Result<(), String> {
        self.verify_at_primary(sim)?;
        self.primary = sim.metadata_leader();
        let Some(primary) = self.primary else {
            return Ok(());
        };
        let streams = sim.replicas[usize::from(primary)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams();
        self.now = sim.realtime_micros();
        self.voters.clear();
        self.learners.clear();
        self.pending.clear();
        self.free.clear();
        self.copies.clear();
        let () = streams.read(|state| {
            let cluster = &state.cluster;
            self.revision = cluster.revision;
            if self
                .previous
                .as_ref()
                .is_some_and(|request| !cluster.has_request(request.request_id))
            {
                self.previous = None;
            }
            if let Some(configuration) = cluster.metadata_configuration() {
                self.voters.extend_from_slice(&configuration.members);
            } else {
                self.voters.extend(0..sim.initial_voters);
            }
            self.learners.extend(
                cluster
                    .bound_nodes()
                    .map(|record| record.slot.get())
                    .filter(|node| {
                        !self.voters.contains(node)
                            && cluster.removed_metadata_voter(*node).is_none()
                    }),
            );
            let held = cluster
                .admitted_nodes(self.now)
                .fold(node_mask(&self.voters), |mask, admission| {
                    mask | node_mask(&[admission.slot.get()])
                });
            self.free.extend(
                (sim.initial_voters..CLUSTER_NODE_SLOTS)
                    .filter(|node| held & node_mask(&[*node]) == 0),
            );
            self.pending.extend(
                cluster
                    .active_operation(self.now)
                    .map(|admission| admission.operation_id),
            );
            self.pending.extend(
                cluster
                    .metadata_transition()
                    .map(|transition| transition.operation_id),
            );
            self.pending.extend(
                cluster
                    .moves
                    .values()
                    .filter(|movement| movement.is_active())
                    .map(|movement| movement.operation_id),
            );
            self.pending.extend(
                cluster
                    .active_placements()
                    .map(|placement| placement.operation_id),
            );
            for &namespace in namespaces {
                if let Some(partition) = state.committed_partition(namespace) {
                    self.copies.push((
                        namespace,
                        partition.replica_set(sim.initial_voters).nodes().to_vec(),
                    ));
                }
            }
        });
        Ok(())
    }
}

impl TryFrom<&WireClusterAction> for ExpectedChange {
    type Error = UnmodeledAction;

    fn try_from(action: &WireClusterAction) -> Result<Self, Self::Error> {
        Ok(match action {
            WireClusterAction::AdmitNode(admission) => Self::Admission {
                slot: admission.requested_slot.ok_or(UnmodeledAction)?,
            },
            WireClusterAction::CancelAdmission { operation_id }
            | WireClusterAction::CancelOperation { operation_id } => Self::Cancel {
                operation_id: *operation_id,
            },
            WireClusterAction::MovePartition(movement) => Self::Move {
                namespace: IggyNamespace::new(
                    usize::try_from(movement.stream_id).map_err(|_| UnmodeledAction)?,
                    usize::try_from(movement.topic_id).map_err(|_| UnmodeledAction)?,
                    usize::try_from(movement.partition_id).map_err(|_| UnmodeledAction)?,
                )
                .inner(),
                target: movement.target_nodes.clone(),
                primary: movement.primary_node,
            },
            WireClusterAction::EvacuateNode { node } => Self::Evacuation { node: *node },
            WireClusterAction::RedistributeNodes { nodes } => {
                let mut nodes = nodes.clone();
                nodes.sort_unstable();
                nodes.dedup();
                Self::Redistribution { nodes }
            }
            WireClusterAction::ReplaceNode { node, spare } => Self::Replacement {
                node: *node,
                spare: *spare,
            },
            WireClusterAction::MaintainNode { node } => Self::Maintenance { node: *node },
            WireClusterAction::PromoteMetadataVoters(promotion) => Self::Promotion {
                nodes: promotion.nodes.clone(),
                primary: promotion.primary_node,
            },
            WireClusterAction::RemoveMetadataVoter { node, primary_node } => Self::Removal {
                node: *node,
                primary: *primary_node,
            },
            WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => return Err(UnmodeledAction),
        })
    }
}

impl ExpectedChange {
    /// Whether `cluster` holds the committed effect of the accepted request
    /// `request_id`. Later phases of the same operation are legal progress.
    fn holds(&self, request_id: u128, cluster: &ClusterState) -> Result<(), String> {
        let Some(record) = cluster.requests.get(&request_id) else {
            // A full history drops its oldest finished operation with every
            // request that names it.
            return if self.history_full(cluster) {
                Ok(())
            } else {
                Err("the cluster holds no record of the request".to_owned())
            };
        };
        let operation_id = record.operation_id;
        let mismatch = |found: &dyn Debug| Err(format!("operation {operation_id} holds {found:?}"));
        match self {
            Self::Admission { slot } => match cluster.admissions.get(&operation_id) {
                Some(admission)
                    if admission.slot.get() == *slot && admission.request_id == request_id =>
                {
                    Ok(())
                }
                found => mismatch(&found),
            },
            Self::Move {
                namespace,
                target,
                primary,
            } => match cluster.moves.get(&operation_id) {
                Some(movement)
                    if movement.namespace == *namespace
                        && movement.target.members == *target
                        && movement.primary_node == *primary
                        && movement.request_id == request_id =>
                {
                    Ok(())
                }
                found => mismatch(&found),
            },
            Self::Promotion { nodes, primary } => {
                match cluster.metadata_transitions.get(&operation_id) {
                    Some(transition)
                        if transition.request_id == request_id
                            && transition.primary_node == *primary
                            && transition.source.epoch.checked_add(1)
                                == Some(transition.target.epoch)
                            && transition
                                .source
                                .members
                                .iter()
                                .chain(nodes)
                                .eq(&transition.target.members) =>
                    {
                        Ok(())
                    }
                    found => mismatch(&found),
                }
            }
            Self::Removal { node, primary } => {
                match cluster.metadata_transitions.get(&operation_id) {
                    Some(transition)
                        if transition.request_id == request_id
                            && transition.primary_node == *primary
                            && transition.source.epoch.checked_add(1)
                                == Some(transition.target.epoch)
                            && transition.source.members.contains(node)
                            && transition
                                .source
                                .members
                                .iter()
                                .filter(|member| *member != node)
                                .eq(&transition.target.members) =>
                    {
                        Ok(())
                    }
                    found => mismatch(&found),
                }
            }
            Self::Evacuation { .. }
            | Self::Redistribution { .. }
            | Self::Replacement { .. }
            | Self::Maintenance { .. } => match cluster.placements.get(&operation_id) {
                Some(placement)
                    if placement.request_id == request_id && self.names(&placement.kind) =>
                {
                    Ok(())
                }
                found => mismatch(&found),
            },
            Self::Cancel {
                operation_id: cancelled,
            } => {
                if operation_id != *cancelled {
                    return Err(format!(
                        "the request names operation {operation_id}, not {cancelled}"
                    ));
                }
                Self::cancelled(operation_id, cluster)
            }
        }
    }

    /// An accepted cancellation leaves its operation cancelled, or a move
    /// cancelling or past a cut that won the source log.
    fn cancelled(operation_id: u64, cluster: &ClusterState) -> Result<(), String> {
        if let Some(admission) = cluster.admissions.get(&operation_id) {
            return (admission.state == AdmissionState::Cancelled)
                .then_some(())
                .ok_or_else(|| format!("admission {operation_id} is {:?}", admission.state));
        }
        if let Some(placement) = cluster.placements.get(&operation_id) {
            return (placement.phase == PlacementPhase::Cancelled)
                .then_some(())
                .ok_or_else(|| format!("placement {operation_id} is {:?}", placement.phase));
        }
        if let Some(transition) = cluster.metadata_transitions.get(&operation_id) {
            return (transition.phase == BootstrapPhase::Cancelled)
                .then_some(())
                .ok_or_else(|| format!("transition {operation_id} is {:?}", transition.phase));
        }
        if let Some(movement) = cluster.moves.get(&operation_id) {
            return (movement.phase != MovePhase::Staging)
                .then_some(())
                .ok_or_else(|| format!("move {operation_id} is still staging"));
        }
        Err(format!("operation {operation_id} is unknown"))
    }

    fn names(&self, kind: &PlacementKind) -> bool {
        match (self, kind) {
            (Self::Evacuation { node }, PlacementKind::Evacuate { node: left, .. })
            | (Self::Maintenance { node }, PlacementKind::Maintain { node: left }) => node == left,
            (Self::Redistribution { nodes }, PlacementKind::Redistribute { nodes: stored }) => {
                nodes == stored
            }
            (
                Self::Replacement { node, spare },
                PlacementKind::Replace {
                    node: left,
                    spare: taken,
                    ..
                },
            ) => node == left && spare == taken,
            _ => false,
        }
    }

    fn history_full(&self, cluster: &ClusterState) -> bool {
        let full = |len: usize| len >= MAX_CLUSTER_OPERATIONS;
        match self {
            Self::Admission { .. } => full(cluster.admissions.len()),
            Self::Move { .. } => full(cluster.moves.len()),
            Self::Promotion { .. } | Self::Removal { .. } => {
                full(cluster.metadata_transitions.len())
            }
            Self::Evacuation { .. }
            | Self::Redistribution { .. }
            | Self::Replacement { .. }
            | Self::Maintenance { .. } => full(cluster.placements.len()),
            Self::Cancel { .. } => {
                full(cluster.admissions.len())
                    || full(cluster.moves.len())
                    || full(cluster.metadata_transitions.len())
                    || full(cluster.placements.len())
            }
        }
    }
}

pub const OUTCOMES: &[Outcome] = &[
    Outcome::Ok,
    Outcome::RevisionChanged,
    Outcome::RequestMismatch,
];

pub fn admission(node: u8, now: u64) -> WireClusterAction {
    WireClusterAction::AdmitNode(WireAdmitNode {
        requested_slot: Some(node),
        endpoint: WireNodeEndpoint {
            name: WireName::new(format!("node-{node}")).expect("node name"),
            ip: WireName::new("127.0.0.1").expect("address"),
            tcp: 8090 + u16::from(node),
            replica: 9090 + u16::from(node),
            quic: 0,
            http: 0,
            websocket: 0,
        },
        rack: None,
        grant_verifier: [node; 32],
        expires_at_us: now.saturating_add(60_000_000),
    })
}

pub fn sample(
    shadow: &mut Shadow,
    outcome: Outcome,
    prng: &mut Xoshiro256PlusPlus,
    _options: &WorkloadOptions,
) -> Option<Input> {
    let roster = &mut shadow.cluster;
    let primary = roster.primary?;
    if outcome == Outcome::RequestMismatch {
        let previous = roster.previous.as_ref()?;
        let mut changed = previous.clone();
        changed.action = if matches!(changed.action, WireClusterAction::CancelAdmission { .. }) {
            WireClusterAction::MaintainNode { node: primary }
        } else {
            WireClusterAction::CancelAdmission {
                operation_id: roster.revision.max(1),
            }
        };
        return Some(changed);
    }
    if outcome == Outcome::Ok
        && let Some(previous) = &roster.previous
        && prng.random_ratio(1, 5)
    {
        return Some(previous.clone());
    }
    let node = *roster.voters.choose(prng)?;
    let action = match prng.random_range(0..8) {
        0 => admission(*roster.free.choose(prng)?, roster.now),
        1 => WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![*roster.learners.choose(prng)?],
            primary_node: primary,
        }),
        2 if node != primary => WireClusterAction::RemoveMetadataVoter {
            node,
            primary_node: primary,
        },
        3 => WireClusterAction::EvacuateNode { node },
        4 => WireClusterAction::RedistributeNodes {
            nodes: roster.voters.clone(),
        },
        5 => WireClusterAction::ReplaceNode {
            node,
            spare: *roster.learners.choose(prng)?,
        },
        6 if !roster.pending.is_empty() => WireClusterAction::CancelAdmission {
            operation_id: *roster.pending.choose(prng)?,
        },
        _ => {
            let (namespace, source) = roster.copies.choose(prng)?;
            let mut voters = roster.voters.clone();
            voters.extend_from_slice(&roster.learners);
            voters.shuffle(prng);
            voters.truncate(source.len());
            if voters == *source {
                voters.rotate_left(1);
            }
            WireClusterAction::MovePartition(WireMovePartition {
                stream_id: u32::try_from(namespace.stream_id()).ok()?,
                topic_id: u32::try_from(namespace.topic_id()).ok()?,
                partition_id: u32::try_from(namespace.partition_id()).ok()?,
                primary_node: *voters.choose(prng)?,
                target_nodes: voters,
            })
        }
    };
    let request = Box::new(ManageClusterRequest {
        request_id: prng.random::<u128>().max(1),
        expected_revision: if outcome == Outcome::RevisionChanged {
            roster.revision.wrapping_sub(1)
        } else {
            roster.revision
        },
        action,
    });
    Some(request)
}

pub fn build_message(
    client: &SimClient,
    input: &ManageClusterRequest,
) -> Message<RoutedRequestHeader> {
    client.build_request(Operation::ManageCluster, &input.to_bytes())
}

pub const fn classify_reply(code: u32) -> Outcome {
    Outcome::from_u32(code).expect("on_reply checked the metadata result code")
}

pub fn predicted_effect(input: &ManageClusterRequest, outcome: Outcome) -> Effect {
    if outcome != Outcome::Ok {
        return Effect::None;
    }
    ExpectedChange::try_from(&input.action).map_or(Effect::None, |change| Effect::ClusterChange {
        request_id: input.request_id,
        change,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::StorageIncarnation;
    use metadata::stm::cluster::{MoveRecord, RequestRecord, StoredConfiguration};

    const OPERATION: u64 = 9;
    const MOVE_REQUEST: u128 = 5;
    const CANCEL_REQUEST: u128 = 6;

    #[test]
    fn given_an_accepted_move_when_the_committed_record_disagrees_should_report_the_request() {
        let request = move_request(&[1, 3, 0], 3);
        let mut cluster = cluster_with_move(MovePhase::Staging);
        let mut shadow = accepted(&request);
        assert_eq!(shadow.cluster.verify(&cluster, OPERATION - 1), Ok(()));
        assert_eq!(
            shadow.cluster.verified(),
            0,
            "an unapplied commit is not checked"
        );
        assert_eq!(shadow.cluster.verify(&cluster, OPERATION), Ok(()));
        assert_eq!(shadow.cluster.verified(), 1);
        for wrong in [move_request(&[1, 3, 0], 1), move_request(&[0, 1, 3], 3)] {
            let violation = accepted(&wrong)
                .cluster
                .verify(&cluster, OPERATION)
                .expect_err("a prediction the record contradicts");
            assert!(
                violation.contains(&MOVE_REQUEST.to_string()),
                "the violation names the request: {violation}"
            );
        }
        cluster.requests.clear();
        let violation = accepted(&request)
            .cluster
            .verify(&cluster, OPERATION)
            .expect_err("an accepted request the cluster lost");
        assert!(violation.contains("no record"), "{violation}");
    }

    #[test]
    fn given_an_accepted_cancel_when_the_move_still_stages_should_report_it() {
        let cancel = Box::new(ManageClusterRequest {
            request_id: CANCEL_REQUEST,
            expected_revision: OPERATION,
            action: WireClusterAction::CancelAdmission {
                operation_id: OPERATION,
            },
        });
        let mut cluster = cluster_with_move(MovePhase::Staging);
        let _: Option<RequestRecord> = cluster.requests.insert(
            CANCEL_REQUEST,
            RequestRecord {
                fingerprint: [1; 32],
                operation_id: OPERATION,
            },
        );
        let mut shadow = accepted(&cancel);
        let violation = shadow
            .cluster
            .verify(&cluster, OPERATION)
            .expect_err("a move staging after an accepted cancel");
        assert!(violation.contains("still staging"), "{violation}");
        let cut = MovePhase::CutCommitted {
            cut_op: 4,
            cut_checksum: 7,
            cut_view: 0,
            target_view: 1,
        };
        for phase in [
            MovePhase::Cancelling,
            MovePhase::Abandoned,
            cut,
            MovePhase::Completed,
        ] {
            cluster.moves.get_mut(&OPERATION).expect("the move").phase = phase;
            assert_eq!(
                shadow.cluster.verify(&cluster, OPERATION),
                Ok(()),
                "{phase:?}"
            );
        }
    }

    #[test]
    fn given_a_refused_cluster_request_should_predict_no_change() {
        let request = move_request(&[1, 3, 0], 3);
        for outcome in [Outcome::RevisionChanged, Outcome::RequestMismatch] {
            assert!(matches!(predicted_effect(&request, outcome), Effect::None));
        }
        assert!(matches!(
            predicted_effect(&request, Outcome::Ok),
            Effect::ClusterChange {
                request_id: MOVE_REQUEST,
                ..
            }
        ));
    }

    fn accepted(request: &Input) -> Shadow {
        let mut shadow = Shadow::new(Vec::new());
        shadow.cluster.accepted(request, OPERATION);
        let applied = shadow.apply(predicted_effect(request, Outcome::Ok));
        assert!(applied.applied);
        shadow
    }

    fn namespace() -> u64 {
        IggyNamespace::new(1, 1, 0).inner()
    }

    fn move_request(target: &[u8], primary: u8) -> Input {
        Box::new(ManageClusterRequest {
            request_id: MOVE_REQUEST,
            expected_revision: OPERATION - 1,
            action: WireClusterAction::MovePartition(WireMovePartition {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                target_nodes: target.to_vec(),
                primary_node: primary,
            }),
        })
    }

    fn cluster_with_move(phase: MovePhase) -> ClusterState {
        let mut cluster = ClusterState::default();
        let _: Option<RequestRecord> = cluster.requests.insert(
            MOVE_REQUEST,
            RequestRecord {
                fingerprint: [0; 32],
                operation_id: OPERATION,
            },
        );
        let _: Option<MoveRecord> = cluster.moves.insert(
            OPERATION,
            MoveRecord {
                operation_id: OPERATION,
                request_id: MOVE_REQUEST,
                namespace: namespace(),
                partition_incarnation: 3,
                source: StoredConfiguration {
                    epoch: 0,
                    members: vec![0, 1, 2],
                    incarnations: Vec::new(),
                },
                target: StoredConfiguration {
                    epoch: 1,
                    members: vec![1, 3, 0],
                    incarnations: [1_u8, 3, 0]
                        .iter()
                        .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                        .collect(),
                },
                primary_node: 3,
                phase,
                acked_nodes: 0,
                released_nodes: 0,
                created_at_us: 0,
                updated_op: OPERATION,
                staged_nodes: 0,
                store_checks: BTreeMap::new(),
                waived_nodes: 0,
                abandonment: None,
                retained_donors: BTreeMap::new(),
                superseded_by: None,
            },
        );
        cluster
    }
}
