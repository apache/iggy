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

use crate::partition_release_activation::PartitionReleaseActivation;
use crate::primary_rebalance::consensus_ready;
use crate::{FrameOrigin, IggyShard, MetadataSubmit, RestorableMetadataStm, ShardsTable};
use consensus::MetadataHandle;
use iggy_binary_protocol::requests::cluster::{
    ReportClusterTransitionRequest, WireActivationReadiness,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, ForwardCompletionHeader, Operation, PrepareHeader, WireDecode,
    WireEncode,
};
use iggy_common::{StorageIncarnation, calculate_checksum};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{MessageBus, ReplicaLinkId};
use metadata::stm::activation::{
    ActivationGroup, ActivationGroupKey, ActivationOperation, ActivationPhase, TARGET_RELEASE_LEVEL,
};
use partitions::release_activation::ReleaseActivationBarrier;
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use server_common::{Message, MessageBag};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::time::{Duration, Instant};

const ROUND_TIMEOUT: Duration = Duration::from_secs(2);
const STEP_INTERVAL: Duration = Duration::from_millis(250);
const PARTITION_BATCH: usize = 16;

/// Shard-local readiness round and progress through the frozen inventory.
#[derive(Default)]
pub struct ReleaseActivationCoordinator {
    round: Option<ReadinessRound>,
    next_step: Option<Instant>,
    next_partition_step: Option<Instant>,
    partition_scan: Option<(u64, ActivationGroupKey)>,
}

struct ReadinessRound {
    probe: WireActivationReadiness,
    view: u32,
    expires: Instant,
    required: BTreeMap<u8, StorageIncarnation>,
    ready: BTreeMap<u8, ReplicaLinkId>,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    pub(crate) async fn tick_release_activation(&self) {
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        let Some(disk) = self.bus.release_activation_disk() else {
            return;
        };
        if !metadata.applied_frontier().storage_verified() || !consensus_ready(consensus) {
            return;
        }
        let now = self.bus.monotonic_now();
        {
            let mut coordinator = self.release_activation.borrow_mut();
            if coordinator.next_step.is_some_and(|next| now < next) {
                return;
            }
            coordinator.next_step = Some(now + STEP_INTERVAL);
        }
        let own = consensus.node_id();
        let view = consensus.view();
        let action = metadata.mux_stm.streams().read(|state| {
            let activation = state.cluster.activation.active()?;
            if activation.phase == ActivationPhase::Intent {
                if consensus.is_primary() {
                    return Some(
                        self.activation_probe_or_dispatch(activation, own, disk, view, now),
                    );
                }
                return None;
            }

            let (key, group) = activation
                .groups
                .iter()
                .find(|(key, _)| key.namespace == METADATA_GROUP)?;
            if let Some(barrier) = group.barrier {
                if group
                    .participants
                    .iter()
                    .any(|member| member.slot == own && member.disk == disk)
                    && group.crossed_slots & (1 << own) == 0
                {
                    if metadata.release_activation_checkpoint_ready(barrier.op) {
                        return Some(Step::Commit(
                            ReportClusterTransitionRequest::ActivationCrossed {
                                generation: activation.generation,
                                namespace: key.namespace,
                                incarnation: key.incarnation,
                                configuration_epoch: key.configuration_epoch,
                                node: own,
                                disk: disk.into(),
                                barrier_op: barrier.op,
                                barrier_checksum: barrier.checksum,
                            },
                        ));
                    }
                    return None;
                }
            } else if consensus.is_primary() {
                return Some(Step::Commit(
                    ReportClusterTransitionRequest::OrderMetadataActivationBarrier {
                        generation: activation.generation,
                    },
                ));
            }

            if consensus.is_primary()
                && activation.groups.values().all(ActivationGroup::all_crossed)
            {
                return Some(Step::Commit(
                    ReportClusterTransitionRequest::FinishActivation {
                        generation: activation.generation,
                    },
                ));
            }
            None
        });

        match action {
            Some(Step::Commit(report)) => {
                self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
            }
            Some(Step::Challenge { probe, targets }) => {
                let message = readiness_frame(consensus.cluster(), view, own, probe)
                    .into_generic()
                    .into_frozen();
                for node in targets {
                    if self.bus.authenticated_metadata_link(node).is_some() {
                        let _sent = self.bus.send_to_replica(node, message.clone()).await;
                    }
                }
            }
            None => self.release_activation.borrow_mut().round = None,
        }
    }

    fn activation_probe_or_dispatch(
        &self,
        activation: &ActivationOperation,
        own: u8,
        disk: StorageIncarnation,
        view: u32,
        now: Instant,
    ) -> Step {
        let mut coordinator = self.release_activation.borrow_mut();
        let round = coordinator
            .round
            .get_or_insert_with(|| new_round(activation, self.next_forward_nonce(own), view, now));
        if round.probe.generation != activation.generation
            || round.view != view
            || now >= round.expires
        {
            *round = new_round(activation, self.next_forward_nonce(own), view, now);
        }
        if round.required.get(&own) == Some(&disk)
            && round.required.keys().all(|&node| {
                node == own
                    || round.ready.get(&node).is_some_and(|&link| {
                        self.bus.authenticated_metadata_link(node) == Some(link)
                    })
            })
        {
            return Step::Commit(ReportClusterTransitionRequest::AuthorizeActivation {
                generation: activation.generation,
                inventory_digest: round.probe.inventory_digest,
            });
        }
        let targets = round
            .required
            .keys()
            .copied()
            .filter(|&node| node != own)
            .collect();
        Step::Challenge {
            probe: round.probe,
            targets,
        }
    }

    /// A missing readiness witness from this coordinator's current authenticated round.
    pub fn release_activation_readiness_blocker(&self) -> Option<(u64, u8, StorageIncarnation)> {
        let metadata = self.plane.metadata();
        let consensus = metadata.consensus.as_ref()?;
        let coordinator = self.release_activation.borrow();
        let round = coordinator.round.as_ref()?;
        if !consensus.is_primary() || consensus.view() != round.view {
            return None;
        }
        round.required.iter().find_map(|(&node, &disk)| {
            let ready = if node == consensus.node_id() {
                self.bus.release_activation_disk() == Some(disk)
            } else {
                self.bus.monotonic_now() < round.expires
                    && round.ready.get(&node).is_some_and(|&link| {
                        self.bus.authenticated_metadata_link(node) == Some(link)
                    })
            };
            (!ready).then_some((round.probe.generation, node, disk))
        })
    }

    /// Revalidate the authenticated round when the metadata owner takes the proposal.
    pub fn can_authorize_release_activation(
        &self,
        generation: u64,
        inventory_digest: [u8; 32],
    ) -> bool {
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return false;
        };
        let coordinator = self.release_activation.borrow();
        let Some(round) = coordinator.round.as_ref() else {
            return false;
        };
        consensus.is_primary()
            && round.view == consensus.view()
            && self.bus.monotonic_now() < round.expires
            && round.probe.generation == generation
            && round.probe.inventory_digest == inventory_digest
            && round.required.iter().all(|(&node, &disk)| {
                if node == consensus.node_id() {
                    self.bus.release_activation_disk() == Some(disk)
                } else {
                    round.ready.get(&node).is_some_and(|&link| {
                        self.bus.authenticated_metadata_link(node) == Some(link)
                    })
                }
            })
    }

    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    pub(crate) async fn tick_release_activation_partitions(&self) {
        let Some(disk) = self.bus.release_activation_disk() else {
            return;
        };
        let now = self.bus.monotonic_now();
        let plans = self.plane.metadata().mux_stm.streams().read(|state| {
            let Some(activation) = state.cluster.activation.active() else {
                return Vec::new();
            };
            let Some(authorized_op) = activation.dispatch_authorized_op else {
                return Vec::new();
            };
            let mut coordinator = self.release_activation.borrow_mut();
            if coordinator
                .next_partition_step
                .is_some_and(|next| now < next)
            {
                return Vec::new();
            }
            coordinator.next_partition_step = Some(now + STEP_INTERVAL);
            let start = coordinator
                .partition_scan
                .filter(|(generation, _)| *generation == activation.generation)
                .map_or(Unbounded, |(_, cursor)| Excluded(cursor));
            let inspected = activation.groups.range((start, Unbounded));
            let mut last = None;
            let mut plans = Vec::new();
            for (key, group) in inspected {
                if key.namespace == METADATA_GROUP
                    || self
                        .partition_shards
                        .shard_for(&IggyNamespace::from_raw(key.namespace))
                        != self.id
                {
                    continue;
                }
                if let Some(binding) = group.participants.iter().find(|binding| {
                    binding.disk == disk && group.crossed_slots & (1 << binding.slot) == 0
                }) {
                    plans.push((
                        binding.slot,
                        ReleaseActivationBarrier {
                            generation: activation.generation,
                            authorized_op,
                            namespace: key.namespace,
                            incarnation: key.incarnation,
                            configuration_epoch: key.configuration_epoch,
                            source_level: activation.source_level,
                            target_level: activation.target_level,
                            inventory_digest: activation.inventory_digest(),
                        },
                    ));
                    if plans.len() == PARTITION_BATCH {
                        last = Some((activation.generation, *key));
                        break;
                    }
                }
            }
            coordinator.partition_scan = last;
            plans
        });

        for (node, barrier) in plans {
            match self.release_activation_partition_step(barrier, barrier.generation) {
                PartitionReleaseActivation::Waiting => {}
                PartitionReleaseActivation::Propose(request) => {
                    let (reply, _unread) = crate::channel(1);
                    self.dispatch_partition_submit(request, reply, None, None)
                        .await;
                }
                PartitionReleaseActivation::Crossed(crossing) => {
                    self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                        ReportClusterTransitionRequest::ActivationCrossed {
                            generation: barrier.generation,
                            namespace: barrier.namespace,
                            incarnation: barrier.incarnation,
                            configuration_epoch: barrier.configuration_epoch,
                            node,
                            disk: disk.into(),
                            barrier_op: crossing.op,
                            barrier_checksum: crossing.checksum,
                        },
                    ));
                }
            }
        }
    }

    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    pub(super) async fn consume_release_activation_frame(
        &self,
        message: &MessageBag,
        origin: FrameOrigin,
    ) -> bool {
        let MessageBag::ForwardCompletion(frame) = message else {
            return false;
        };
        if frame.header().operation != Operation::ReportClusterTransition {
            return false;
        }
        match ReportClusterTransitionRequest::decode_from(frame.body()) {
            Ok(ReportClusterTransitionRequest::ActivationReadiness(readiness)) => {
                if frame.header().checksum_body == u128::from(calculate_checksum(frame.body())) {
                    self.handle_activation_readiness(frame.header(), readiness, origin)
                        .await;
                }
                true
            }
            Ok(ReportClusterTransitionRequest::ActivationCrossed { .. }) => {
                origin.link.is_none_or(|link| {
                    self.bus.authenticated_metadata_link(origin.link_node) != Some(link)
                })
            }
            _ => false,
        }
    }

    #[expect(
        clippy::future_not_send,
        reason = "shard state lives on its own executor"
    )]
    async fn handle_activation_readiness(
        &self,
        header: &ForwardCompletionHeader,
        mut frame: WireActivationReadiness,
        origin: FrameOrigin,
    ) {
        let Some(link) = origin.link else { return };
        if self.bus.authenticated_metadata_link(origin.link_node) != Some(link) {
            return;
        }
        let metadata = self.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        if header.cluster != consensus.cluster()
            || header.view != consensus.view()
            || !metadata.applied_frontier().storage_verified()
            || !consensus_ready(consensus)
        {
            return;
        }

        if frame.boot == 0 {
            let Some(disk) = self.bus.release_activation_disk() else {
                return;
            };
            let own = consensus.node_id();
            if consensus.primary_node(header.view) != origin.link_node
                || frame.target_level != TARGET_RELEASE_LEVEL
                || !metadata.mux_stm.streams().read(|state| {
                    state.cluster.activation.active().is_some_and(|activation| {
                        activation.generation == frame.generation
                            && activation.phase == ActivationPhase::Intent
                            && activation.inventory_digest() == frame.inventory_digest
                            && activation.groups.values().any(|group| {
                                group
                                    .participants
                                    .iter()
                                    .any(|member| member.slot == own && member.disk == disk)
                            })
                    })
                })
            {
                return;
            }
            frame.disk = disk.into();
            frame.boot = consensus.incarnation();
            let reply = readiness_frame(header.cluster, header.view, own, frame);
            let _sent = self
                .bus
                .send_to_replica(origin.link_node, reply.into_generic().into_frozen())
                .await;
        } else if consensus.is_primary() {
            let mut coordinator = self.release_activation.borrow_mut();
            let Some(round) = coordinator.round.as_mut() else {
                return;
            };
            if round.view == header.view
                && self.bus.monotonic_now() < round.expires
                && frame.generation == round.probe.generation
                && frame.challenge == round.probe.challenge
                && frame.target_level == round.probe.target_level
                && frame.inventory_digest == round.probe.inventory_digest
                && round.required.get(&origin.link_node).copied() == Some(frame.disk.into())
            {
                let _previous = round.ready.insert(origin.link_node, link);
            }
        }
    }
}

enum Step {
    Commit(ReportClusterTransitionRequest),
    Challenge {
        probe: WireActivationReadiness,
        targets: Vec<u8>,
    },
}

fn new_round(
    activation: &ActivationOperation,
    challenge: u128,
    view: u32,
    now: Instant,
) -> ReadinessRound {
    ReadinessRound {
        probe: WireActivationReadiness {
            generation: activation.generation,
            challenge,
            inventory_digest: activation.inventory_digest(),
            target_level: activation.target_level,
            boot: 0,
            disk: 0,
        },
        required: activation
            .groups
            .values()
            .flat_map(|group| {
                group
                    .participants
                    .iter()
                    .map(|member| (member.slot, member.disk))
            })
            .collect(),
        view,
        expires: now + ROUND_TIMEOUT,
        ready: BTreeMap::new(),
    }
}

fn readiness_frame(
    cluster: u128,
    view: u32,
    replica: u8,
    readiness: WireActivationReadiness,
) -> Message<ForwardCompletionHeader> {
    let report = ReportClusterTransitionRequest::ActivationReadiness(readiness);
    let bytes = report.to_bytes();
    let size = size_of::<ForwardCompletionHeader>() + bytes.len();
    let mut message = Message::<ForwardCompletionHeader>::new(size);
    message.as_mut_slice()[size_of::<ForwardCompletionHeader>()..].copy_from_slice(&bytes);
    message.transmute_header(|_, header: &mut ForwardCompletionHeader| {
        header.command = Command::ForwardCompletion;
        header.cluster = cluster;
        header.view = view;
        header.replica = replica;
        header.operation = Operation::ReportClusterTransition;
        header.size = u32::try_from(size).expect("fixed size activation readiness frame");
        header.checksum_body = u128::from(calculate_checksum(&bytes));
        header.seal();
    })
}
