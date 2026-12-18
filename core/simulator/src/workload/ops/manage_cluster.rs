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

use consensus::MetadataHandle;
use iggy_binary_protocol::primitives::cluster::{CLUSTER_NODE_SLOTS, WireNodeEndpoint};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireAdmitNode, WireClusterAction, WireMovePartition,
    WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Operation, RoutedRequestHeader, WireEncode, WireName};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::node_mask;
use rand::RngExt;
use rand::seq::{IndexedRandom, SliceRandom};
use rand_xoshiro::Xoshiro256PlusPlus;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::Simulator;
use crate::client::SimClient;
use crate::workload::effect::Effect;
use crate::workload::options::WorkloadOptions;
use crate::workload::shadow::Shadow;

pub use metadata::stm::result::ManageClusterResult as Outcome;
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
}

impl Roster {
    pub fn accepted(&mut self, input: &Input) {
        self.previous = Some(input.clone());
    }

    pub fn observe(&mut self, sim: &Simulator, namespaces: &[IggyNamespace]) {
        self.primary = sim.metadata_leader();
        let Some(primary) = self.primary else {
            return;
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

pub const fn predicted_effect(_input: &ManageClusterRequest, _outcome: Outcome) -> Effect {
    Effect::None
}
