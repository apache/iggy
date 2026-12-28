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

use crate::shell::ServerShard;
use ahash::AHashSet;
use configs::server::ServerConfig;
use consensus::{
    BootstrapEndpoint, GroupConfiguration, MetadataBootstrap, MetadataHandle, is_caught_up_primary,
};
use iggy_common::ReplicaEndpoint;
use iggy_common::{ClusterOperationState, StorageIncarnation};
use message_bus::replica::auth;
use message_bus::replica::join::{
    DirectoryMember, JoinAcceptance, JoinAuthority, JoinDecision, JoinRefusal, JoinRequest,
    JoinVoters,
};
use message_bus::{DirectoryPeer, MessageBus};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{AdmissionRecord, ClusterState, NodeBinding, StoredConfiguration};
use std::cell::RefCell;
use std::rc::{Rc, Weak};
use tracing::{info, warn};

/// Decides join binds on shard 0 of a seed against committed admissions. Only
/// the metadata primary submits a bind, and a backup answers `Unavailable`.
pub struct ServerJoinAuthority {
    shard: Weak<ServerShard>,
    cluster_id: u128,
    static_members: Vec<DirectoryMember>,
    formation: Option<Vec<u8>>,
    /// Operations with a bind submitted from this seed and not answered yet.
    binds_in_flight: Rc<RefCell<AHashSet<u64>>>,
}

/// What the committed state says about one bind request.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Assessment {
    /// The operation is bound to the presenting disk.
    Accept {
        slot: u8,
        endpoint: ReplicaEndpoint,
    },
    /// The operation waits for a disk and the request may bind it.
    Bind,
    Refuse(JoinRefusal),
}

impl Assessment {
    fn at_seed(self, decides: bool) -> Self {
        match self {
            Self::Bind | Self::Refuse(_) if !decides => Self::Refuse(JoinRefusal::Unavailable),
            assessment @ (Self::Accept { .. } | Self::Bind | Self::Refuse(_)) => assessment,
        }
    }
}

impl ServerJoinAuthority {
    #[must_use]
    pub fn new(shard: Weak<ServerShard>, config: &ServerConfig) -> Self {
        Self {
            shard,
            cluster_id: auth::cluster_domain_id(&config.cluster.name),
            static_members: static_members(config),
            formation: serde_json::to_vec(&config.cluster.nodes).ok(),
            binds_in_flight: Rc::default(),
        }
    }

    /// Tell a disk that asks with operation 0 where it stands: the evidence of
    /// its removal, or the current voters while it holds its slot. Only a seed
    /// that `decides` answers with a final reason.
    fn answer_member(
        &self,
        state: &ClusterState,
        request: &JoinRequest,
        presented_certificate: Option<[u8; 32]>,
        decides: bool,
        certificate: impl Fn(u8) -> Option<[u8; 32]> + Copy,
    ) -> JoinDecision {
        let refuse = |refusal| {
            JoinDecision::Refused(if decides {
                refusal
            } else {
                JoinRefusal::Unavailable
            })
        };
        let expected = state
            .admissions
            .values()
            .rev()
            .find(|bound| {
                bound.slot.get() == request.slot
                    && bound.bound_incarnation == request.storage_incarnation
            })
            .and_then(|bound| bound.certificate)
            .or_else(|| certificate(request.slot));
        if expected.is_some() && expected != presented_certificate {
            return refuse(JoinRefusal::Consumed);
        }
        if decides
            && let Some(evidence) = removal_evidence(
                state,
                self.cluster_id,
                &self.static_members,
                request.slot,
                request.storage_incarnation,
                certificate,
            )
        {
            return JoinDecision::Removed(evidence);
        }
        current_directory(
            state,
            &self.static_members,
            self.formation.as_deref(),
            request,
            certificate,
        )
        .map_or_else(
            || refuse(JoinRefusal::UnknownOperation),
            JoinDecision::Accepted,
        )
    }

    fn submit_bind(
        &self,
        shard: Rc<ServerShard>,
        request: &JoinRequest,
        certificate: Option<[u8; 32]>,
    ) {
        let operation_id = request.operation_id;
        if !self.binds_in_flight.borrow_mut().insert(operation_id) {
            return;
        }
        let storage_incarnation = request.storage_incarnation;
        let binds_in_flight = Rc::clone(&self.binds_in_flight);
        compio::runtime::spawn(async move {
            let outcome = shard
                .plane
                .metadata()
                .submit_bind_node_in_process(operation_id, storage_incarnation, certificate)
                .await;
            let _: bool = binds_in_flight.borrow_mut().remove(&operation_id);
            match outcome {
                Ok(NodeBinding::Bound(binding)) => info!(
                    operation_id,
                    node_id = %binding.node_id,
                    %storage_incarnation,
                    "bound storage incarnation {storage_incarnation} to node {} for admission {operation_id}",
                    binding.node_id
                ),
                Ok(NodeBinding::Refused(error)) => {
                    warn!(operation_id, "admission {operation_id} refused the bind: {error}");
                }
                Err(error) => warn!(
                    operation_id,
                    ?error,
                    "bind of admission {operation_id} was not committed"
                ),
            }
        })
        .detach();
    }
}

impl JoinAuthority for ServerJoinAuthority {
    fn decide(
        &self,
        request: &JoinRequest,
        presented_certificate: Option<[u8; 32]>,
    ) -> JoinDecision {
        let Some(shard) = self.shard.upgrade() else {
            return JoinDecision::Refused(JoinRefusal::Unavailable);
        };
        let now_us = shard.bus.realtime_micros();
        let metadata = shard.plane.metadata();
        if !metadata.applied_frontier().storage_verified() {
            return JoinDecision::Refused(JoinRefusal::Unavailable);
        }
        let streams = metadata.mux_stm.streams();
        // A refusal ends the join, so it needs a primary that no newer view replaced.
        let decides = metadata.consensus.as_ref().is_some_and(|consensus| {
            is_caught_up_primary(consensus)
                && consensus.has_quorum_lease()
                && consensus.applied_view_start()
        });
        let certificate = |slot: u8| {
            shard
                .bus
                .replica_handshake_ctx()
                .and_then(|ctx| ctx.tls.as_deref())
                .and_then(|tls| {
                    tls.voter_certificates
                        .get(usize::from(slot))
                        .copied()
                        .flatten()
                })
        };
        if request.operation_id == 0 {
            return streams.read(|inner| {
                self.answer_member(
                    &inner.cluster,
                    request,
                    presented_certificate,
                    decides,
                    certificate,
                )
            });
        }
        let record = streams.admission(request.operation_id);
        if record.as_ref().is_some_and(|entry| {
            entry.certificate.is_some() && entry.certificate != presented_certificate
        }) {
            return JoinDecision::Refused(JoinRefusal::Consumed);
        }
        let released = streams.read(|inner| {
            inner
                .cluster
                .is_released_disk(request.slot, request.storage_incarnation)
        });
        match assess(record.as_ref(), request, self.cluster_id, now_us, released).at_seed(decides) {
            Assessment::Accept {
                slot: accepted_slot,
                endpoint,
            } => streams.read(|inner| {
                acceptance(
                    &inner.cluster,
                    &self.static_members,
                    self.formation.as_deref(),
                    accepted_slot,
                    endpoint,
                    certificate,
                )
                .map_or(
                    JoinDecision::Refused(JoinRefusal::Unavailable),
                    JoinDecision::Accepted,
                )
            }),
            Assessment::Refuse(refusal) => {
                if refusal == JoinRefusal::DiskReleased {
                    let slot = request.slot;
                    warn!(
                        operation_id = request.operation_id,
                        slot,
                        storage_incarnation = %request.storage_incarnation,
                        "Slot {slot} released this disk before, so it cannot join there again. Join with a new disk instead."
                    );
                }
                JoinDecision::Refused(refusal)
            }
            Assessment::Bind => {
                self.submit_bind(Rc::clone(&shard), request, presented_certificate);
                JoinDecision::Pending
            }
        }
    }
}

/// Returns encoded committed [`MetadataBootstrap`] evidence proving that
/// `(slot, disk)` was removed from the metadata group, or `None` when the
/// cluster has no committed removal matching that exact slot and disk.
fn removal_evidence(
    cluster: &ClusterState,
    cluster_id: u128,
    static_members: &[DirectoryMember],
    slot: u8,
    disk: StorageIncarnation,
    certificate: impl Fn(u8) -> Option<[u8; 32]>,
) -> Option<Vec<u8>> {
    let record = cluster.metadata_removal_of(slot, disk)?;
    let source = GroupConfiguration::try_from(&record.source).ok()?;
    let target = GroupConfiguration::try_from(&record.target).ok()?;
    let mut endpoints: Vec<BootstrapEndpoint> = record
        .target
        .members
        .iter()
        .copied()
        .zip(record.target.incarnations.iter().copied())
        .filter_map(|(target_slot, incarnation)| {
            let (endpoint, cert) = cluster
                .bound_nodes()
                .find(|admission| admission.slot.get() == target_slot)
                .and_then(|admission| {
                    Some((admission.endpoint.replica_target()?, admission.certificate))
                })
                .or_else(|| {
                    static_members
                        .iter()
                        .find(|peer| {
                            peer.slot == target_slot
                                && cluster.released_slots() & (1 << target_slot) == 0
                        })
                        .map(|peer| (peer.endpoint.clone(), certificate(target_slot)))
                })?;
            Some(BootstrapEndpoint {
                slot: target_slot,
                endpoint,
                storage_incarnation: incarnation,
                certificate: cert,
            })
        })
        .collect();
    endpoints.sort_by_key(|endpoint| endpoint.slot);
    let bootstrap = MetadataBootstrap {
        cluster: cluster_id,
        node: slot,
        operation_id: record.operation_id,
        source,
        target,
        primary: record.primary_node,
        phase: record.phase,
        directory_revision: record.operation_id,
        endpoints,
    };
    Some(bootstrap.to_bytes())
}

pub(super) fn static_members(config: &ServerConfig) -> Vec<DirectoryMember> {
    config
        .cluster
        .roster_replica_endpoints()
        .map(|(slot, endpoint)| DirectoryMember {
            slot,
            storage_incarnation: StorageIncarnation::UNBOUND,
            endpoint,
        })
        .collect()
}

/// Judge `request` against the committed admission `record`. The secret is
/// checked before the binding is revealed, and the slot and endpoint before
/// any bind. A cancelled operation has no verifier left to check it against.
/// A disk that the slot `released` cannot bind it again.
fn assess(
    record: Option<&AdmissionRecord>,
    request: &JoinRequest,
    cluster_id: u128,
    now_us: u64,
    released: bool,
) -> Assessment {
    let Some(record) = record else {
        return Assessment::Refuse(JoinRefusal::UnknownOperation);
    };
    let Some(verifier) = record.verifier else {
        return Assessment::Refuse(JoinRefusal::Cancelled);
    };
    if request.secret.verifier(cluster_id) != verifier {
        return Assessment::Refuse(JoinRefusal::SecretMismatch);
    }
    let presented = request.storage_incarnation;
    let state = record.state_at(now_us);
    if !presented.is_bound()
        || (state == ClusterOperationState::Bound && record.bound_incarnation != presented)
    {
        return Assessment::Refuse(JoinRefusal::Consumed);
    }
    let reserved = record.slot.get();
    if request.slot != reserved {
        return Assessment::Refuse(JoinRefusal::SlotMismatch { admitted: reserved });
    }
    let endpoint = record.endpoint.replica_target();
    if endpoint.as_ref() != Some(&request.endpoint) {
        return Assessment::Refuse(JoinRefusal::EndpointMismatch);
    }
    match (state, endpoint) {
        (ClusterOperationState::Bound, Some(endpoint)) => Assessment::Accept {
            slot: reserved,
            endpoint,
        },
        (ClusterOperationState::Pending, _) if released => {
            Assessment::Refuse(JoinRefusal::DiskReleased)
        }
        (ClusterOperationState::Pending, _) => Assessment::Bind,
        (ClusterOperationState::Expired, _) => Assessment::Refuse(JoinRefusal::Expired),
        _ => Assessment::Refuse(JoinRefusal::Cancelled),
    }
}

/// The acceptance of `joiner_slot`: the directory revision and every other
/// member with its disk and replica endpoint.
fn acceptance(
    state: &ClusterState,
    static_members: &[DirectoryMember],
    formation: Option<&[u8]>,
    joiner_slot: u8,
    endpoint: ReplicaEndpoint,
    certificate: impl Fn(u8) -> Option<[u8; 32]>,
) -> Option<JoinAcceptance> {
    let members = other_members(state, static_members, joiner_slot);
    let configuration = match state.metadata_configuration() {
        Some(group) => Some(join_voters(
            state,
            group,
            &members,
            formation,
            None,
            certificate,
        )?),
        None => None,
    };
    Some(JoinAcceptance {
        configuration,
        slot: joiner_slot,
        endpoint,
        directory_revision: state.revision,
        members,
    })
}

/// The current voters, for a node whose disk holds its slot but that knows no
/// voter which still runs. `None` for every other disk, and while the static
/// roster votes. A stale answer does no harm, so any seed may give it.
fn current_directory(
    state: &ClusterState,
    static_members: &[DirectoryMember],
    formation: Option<&[u8]>,
    request: &JoinRequest,
    certificate: impl Fn(u8) -> Option<[u8; 32]>,
) -> Option<JoinAcceptance> {
    let slot = request.slot;
    if !request.storage_incarnation.is_bound()
        || state.node_disk(slot) != Some(request.storage_incarnation)
        || state.removed_metadata_voter(slot).is_some()
    {
        return None;
    }
    let members = other_members(state, static_members, slot);
    let configuration = join_voters(
        state,
        state.metadata_configuration()?,
        &members,
        formation,
        Some(slot),
        certificate,
    )?;
    Some(JoinAcceptance {
        configuration: Some(configuration),
        slot,
        endpoint: request.endpoint.clone(),
        directory_revision: state.revision,
        members,
    })
}

/// Every member of the directory but `slot`, with its disk and replica endpoint.
fn other_members(
    state: &ClusterState,
    static_members: &[DirectoryMember],
    slot: u8,
) -> Vec<DirectoryMember> {
    let released_slots = state.released_slots();
    let admitted = state.bound_nodes().filter_map(|admission| {
        Some(DirectoryMember {
            slot: admission.slot.get(),
            storage_incarnation: admission.bound_incarnation,
            endpoint: admission.endpoint.replica_target()?,
        })
    });
    let mut members: Vec<DirectoryMember> = admitted
        .chain(
            static_members
                .iter()
                .filter(|member| released_slots & (1 << member.slot) == 0)
                .cloned(),
        )
        .filter(|member| member.slot != slot)
        .collect();
    members.sort_by_key(|member| member.slot);
    members.dedup_by_key(|member| member.slot);
    members
}

/// The voters of `group` without `skipped`, each with the endpoint that
/// `members` names. `None` when `members` misses one of them.
fn join_voters(
    state: &ClusterState,
    group: &StoredConfiguration,
    members: &[DirectoryMember],
    formation: Option<&[u8]>,
    skipped: Option<u8>,
    certificate: impl Fn(u8) -> Option<[u8; 32]>,
) -> Option<JoinVoters> {
    let voters = group
        .members
        .iter()
        .zip(&group.incarnations)
        .filter(|(slot, _)| Some(**slot) != skipped)
        .map(|(&slot, &storage_incarnation)| {
            let member = members.iter().find(|peer| peer.slot == slot)?;
            let admission = state.bound_nodes().find(|admission| {
                admission.slot.get() == slot && admission.bound_incarnation == storage_incarnation
            });
            Some(DirectoryPeer {
                slot,
                storage_incarnation,
                endpoint: member.endpoint.clone(),
                certificate: admission
                    .map_or_else(|| certificate(slot), |admission| admission.certificate),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(JoinVoters {
        released_slots: state.released_slots(),
        formation: formation?.to_vec(),
        epoch: group.epoch,
        members: voters,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::{ServerMetadata, ServerMuxStateMachine};
    use consensus::{BootstrapPhase, ConfigurationEpoch, LocalPipeline, ReplicaSet, VsrConsensus};
    use iggy_common::{
        ClusterNodeEndpoint, ClusterNodeId, IggyByteSize, JoinGrantSecret, JoinGrantVerifier,
    };
    use message_bus::IggyMessageBus;
    use message_bus::replica::auth::{
        ChannelBinding, JoinFrameSender, LinkExtension, LinkPlacement, ReplicaAuth, Transcript,
    };
    use message_bus::replica::join::{JOIN_DIALER_ID, JoinHello};
    use metadata::stm::cluster::{AdmissionState, MetadataTransitionRecord, StoredConfiguration};
    use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
    use server_common::sharding::{METADATA_GROUP, ShardId};
    use shard::shards_table::PapayaShardsTable;
    use shard::{PartitionConsensusConfig, ReplicaTopology, ShardIdentity};
    use std::collections::BTreeMap;
    use std::net::SocketAddr;
    use std::str::FromStr;
    use std::sync::Arc;

    const CLUSTER: u128 = 0x00C0_FFEE;
    const SECRET_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const OPERATION: u64 = 40;
    const NOW_US: u64 = 1_000;
    const DISK: u128 = 0xd15c;
    const OTHER_DISK: u128 = 0x07e5;

    fn verifier() -> JoinGrantVerifier {
        JoinGrantSecret::from_str(SECRET_HEX)
            .expect("secret")
            .verifier(CLUSTER)
    }

    fn record(state: AdmissionState, bound: u128) -> AdmissionRecord {
        AdmissionRecord {
            operation_id: OPERATION,
            request_id: 1,
            slot: ClusterNodeId::try_from(3).expect("slot"),
            endpoint: ClusterNodeEndpoint {
                name: "node-3".to_owned(),
                ip: "10.0.0.3".to_owned(),
                tcp: 8090,
                quic: 8080,
                http: 3000,
                websocket: 8092,
                replica: 8071,
            },
            rack: None,
            verifier: Some(verifier()),
            bound_incarnation: StorageIncarnation::from(bound),
            certificate: None,
            created_at_us: 0,
            expires_at_op_timestamp: NOW_US + 1,
            updated_op: 7,
            state,
        }
    }

    fn request(disk: u128) -> JoinRequest {
        JoinRequest {
            operation_id: OPERATION,
            slot: 3,
            secret: SECRET_HEX.parse().expect("secret"),
            storage_incarnation: StorageIncarnation::from(disk),
            endpoint: "10.0.0.3:8071".parse().expect("endpoint"),
        }
    }

    #[test]
    fn given_a_lagging_seed_when_an_admission_is_missing_or_expired_should_defer_to_another_seed() {
        let pending = record(AdmissionState::Pending, 0);
        for (observed, now, refusal) in [
            (None, NOW_US, JoinRefusal::UnknownOperation),
            (Some(&pending), NOW_US + 2, JoinRefusal::Expired),
        ] {
            let assessment = assess(observed, &request(DISK), CLUSTER, now, false);
            assert_eq!(
                assessment.clone().at_seed(false),
                Assessment::Refuse(JoinRefusal::Unavailable)
            );
            assert_eq!(assessment.at_seed(true), Assessment::Refuse(refusal));
        }
    }

    /// Until a quorum answers it, a primary can miss an admission that a newer
    /// view committed, so its refusal must not end the join.
    #[compio::test]
    async fn given_a_primary_without_a_quorum_lease_when_deciding_should_defer_to_another_seed() {
        let shard = primary_shard();
        let authority = ServerJoinAuthority::new(Rc::downgrade(&shard), &ServerConfig::default());
        let removed_disk = JoinRequest {
            operation_id: 0,
            ..request(DISK)
        };
        let decisions = || {
            [request(DISK), removed_disk.clone()].map(|request| {
                match authority.decide(&request, None) {
                    JoinDecision::Refused(refusal) => Some(refusal),
                    JoinDecision::Pending
                    | JoinDecision::Accepted(_)
                    | JoinDecision::Removed(_) => None,
                }
            })
        };
        let consensus = shard.plane.metadata().consensus.as_ref().expect("metadata");
        assert_eq!(
            decisions(),
            [const { Some(JoinRefusal::UnknownOperation) }; 2]
        );

        let configuration = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[0, 1, 2]).expect("members"),
            &[1, 2, 3].map(StorageIncarnation::from),
        )
        .expect("configuration");
        consensus
            .enter_configuration_in_place(configuration, 0)
            .expect("a wider group");
        consensus.mark_superblock_durable(0, 0);
        assert!(is_caught_up_primary(consensus) && !consensus.has_quorum_lease());
        assert_eq!(decisions(), [const { Some(JoinRefusal::Unavailable) }; 2]);
    }

    #[test]
    fn given_each_request_when_assessing_should_bind_accept_or_refuse_with_its_reason() {
        let pending = record(AdmissionState::Pending, 0);
        let bound = record(AdmissionState::Bound, DISK);
        let cancelled = AdmissionRecord {
            verifier: None,
            ..record(AdmissionState::Cancelled, 0)
        };
        let expired = AdmissionRecord {
            expires_at_op_timestamp: NOW_US - 1,
            ..record(AdmissionState::Pending, 0)
        };
        let wrong_secret = JoinRequest {
            secret: JoinGrantSecret::from(&[9; 32]),
            ..request(DISK)
        };
        let moved = JoinRequest {
            endpoint: "10.0.0.4:8071".parse().expect("endpoint"),
            ..request(DISK)
        };
        let other_slot = JoinRequest {
            slot: 4,
            ..request(DISK)
        };
        let endpoint = "10.0.0.3:8071".parse().expect("endpoint");
        let refuse = Assessment::Refuse;
        let slot_mismatch = refuse(JoinRefusal::SlotMismatch { admitted: 3 });
        let cases = [
            (Some(&pending), request(DISK), Assessment::Bind),
            (
                Some(&bound),
                request(DISK),
                Assessment::Accept { slot: 3, endpoint },
            ),
            (None, request(DISK), refuse(JoinRefusal::UnknownOperation)),
            (
                Some(&pending),
                wrong_secret.clone(),
                refuse(JoinRefusal::SecretMismatch),
            ),
            (
                Some(&cancelled),
                request(DISK),
                refuse(JoinRefusal::Cancelled),
            ),
            (Some(&expired), request(DISK), refuse(JoinRefusal::Expired)),
            (
                Some(&bound),
                request(OTHER_DISK),
                refuse(JoinRefusal::Consumed),
            ),
            (Some(&pending), request(0), refuse(JoinRefusal::Consumed)),
            (Some(&pending), moved, refuse(JoinRefusal::EndpointMismatch)),
            (Some(&pending), other_slot.clone(), slot_mismatch.clone()),
            (Some(&bound), other_slot, slot_mismatch),
        ];
        for (record, request, expected) in cases {
            assert_eq!(
                assess(record, &request, CLUSTER, NOW_US, false),
                expected,
                "{expected:?}"
            );
        }
        assert_eq!(
            assess(Some(&bound), &wrong_secret, CLUSTER + 1, NOW_US, false),
            refuse(JoinRefusal::SecretMismatch),
            "a secret of another cluster reveals nothing about the operation"
        );
        for (record, expected) in [
            (&pending, refuse(JoinRefusal::DiskReleased)),
            (&expired, refuse(JoinRefusal::Expired)),
        ] {
            assert_eq!(
                assess(Some(record), &request(DISK), CLUSTER, NOW_US, true),
                expected,
                "a disk that the slot released binds nothing"
            );
        }
    }

    #[test]
    fn given_cluster_state_when_accepting_should_list_every_other_member_with_its_endpoint() {
        let static_members: Vec<DirectoryMember> = (0..3)
            .map(|slot| DirectoryMember {
                slot,
                storage_incarnation: StorageIncarnation::UNBOUND,
                endpoint: SocketAddr::from(([10, 0, 0, slot], 8071))
                    .try_into()
                    .unwrap(),
            })
            .collect();
        let mut other = record(AdmissionState::Bound, OTHER_DISK);
        other.operation_id = OPERATION + 1;
        other.slot = ClusterNodeId::try_from(5).expect("slot");
        other.endpoint.ip = "10.0.0.5".to_owned();
        let pending = AdmissionRecord {
            operation_id: OPERATION + 2,
            slot: ClusterNodeId::try_from(6).expect("slot"),
            ..record(AdmissionState::Pending, 0)
        };
        let state = ClusterState {
            revision: 11,
            admissions: BTreeMap::from([
                (OPERATION, record(AdmissionState::Bound, DISK)),
                (other.operation_id, other),
                (pending.operation_id, pending),
            ]),
            requests: BTreeMap::new(),
            ..ClusterState::default()
        };
        let endpoint = "10.0.0.3:8071".parse().expect("endpoint");

        let accepted =
            acceptance(&state, &static_members, None, 3, endpoint, |_| None).expect("accepted");

        assert_eq!(accepted.slot, 3);
        assert_eq!(accepted.directory_revision, 11);
        let mut expected = static_members;
        expected.push(DirectoryMember {
            slot: 5,
            storage_incarnation: StorageIncarnation::from(OTHER_DISK),
            endpoint: "10.0.0.5:8071".parse().expect("endpoint"),
        });
        assert_eq!(accepted.members, expected);
    }

    #[test]
    fn given_a_member_that_fell_behind_when_asking_should_name_the_current_voters_but_itself() {
        let admitted = |slot: u8, bound: u128| {
            let mut admission = record(AdmissionState::Bound, bound);
            admission.operation_id = OPERATION + u64::from(slot);
            admission.slot = ClusterNodeId::try_from(slot).expect("slot");
            admission.endpoint.ip = format!("10.0.0.{slot}");
            (admission.operation_id, admission)
        };
        let mut state = ClusterState {
            revision: 40,
            admissions: BTreeMap::from([admitted(4, 0x14), admitted(5, 0x15), admitted(6, 0x16)]),
            static_bindings: BTreeMap::from([(0, disk(0x10)), (1, disk(0x11)), (2, disk(0x12))]),
            ..ClusterState::default()
        };
        let ask = |cluster: &ClusterState, slot: u8, incarnation: u128| {
            let request = JoinRequest {
                operation_id: 0,
                slot,
                secret: JoinGrantSecret::from([0; 32]),
                storage_incarnation: disk(incarnation),
                endpoint: "10.0.0.9:8071".parse().expect("endpoint"),
            };
            current_directory(cluster, &static_members(), Some(b"[]"), &request, |_| None)
        };
        assert_eq!(
            ask(&state, 6, 0x16),
            None,
            "every node knows the static roster"
        );

        state.metadata_configuration = Some(StoredConfiguration {
            epoch: 5,
            members: vec![4, 5],
            incarnations: vec![disk(0x14), disk(0x15)],
        });
        for (slot, incarnation, expected) in
            [(6, 0x16, &[4, 5][..]), (5, 0x15, &[4]), (2, 0x12, &[4, 5])]
        {
            let answer = ask(&state, slot, incarnation).expect("a member that fell behind");
            assert_eq!(answer.directory_revision, 40);
            let voters = answer.configuration.expect("the voters").members;
            assert_eq!(
                voters.iter().map(|voter| voter.slot).collect::<Vec<_>>(),
                expected
            );
        }
        assert_eq!(ask(&state, 6, 0x99), None, "another disk holds the slot");
        assert_eq!(ask(&state, 7, 0x17), None, "no disk holds the slot");
        assert_eq!(ask(&state, 6, 0), None, "an unbound disk");

        insert(
            &mut state,
            30,
            (4, &[2, 4, 5], &[0x12, 0x14, 0x15]),
            (&[4, 5], &[0x14, 0x15]),
        );
        assert_eq!(ask(&state, 2, 0x12), None, "a removed voter has to stop");
    }

    #[test]
    fn given_removals_across_slot_reuse_when_an_old_disk_asks_should_answer_with_its_own_removal_only()
     {
        let members = static_members();
        let mut state = ClusterState {
            static_bindings: BTreeMap::from([(0, disk(0x10)), (1, disk(0x11)), (2, disk(0x12))]),
            ..ClusterState::default()
        };
        let evidence = |cluster: &ClusterState, disk_id: u128| {
            removal_evidence(cluster, CLUSTER, &members, 2, disk(disk_id), |_| None)
                .map(|bytes| MetadataBootstrap::decode(&bytes).expect("evidence decodes"))
        };
        insert(
            &mut state,
            20,
            (0, &[0, 1, 2], &[]),
            (&[0, 1], &[0x10, 0x11]),
        );
        let static_removal = evidence(&state, 0x12).expect("the static disk left at op 20");
        assert_eq!(static_removal.operation_id, 20);
        assert_eq!(u64::from(static_removal.source.epoch()), 0);
        assert!(static_removal.target.members().member(2).is_none());
        assert_eq!(
            evidence(&state, 0x99),
            None,
            "another disk was never removed"
        );
        assert_eq!(evidence(&state, 0), None, "an unbound disk proves nothing");

        insert(
            &mut state,
            30,
            (1, &[0, 1], &[0x10, 0x11]),
            (&[0, 1, 2], &[0x10, 0x11, 0x22]),
        );
        assert_eq!(evidence(&state, 0x22), None, "the new occupant votes");
        assert_eq!(
            evidence(&state, 0x12).map(|proof| proof.operation_id),
            Some(20),
            "slot reuse keeps the removal of the old disk"
        );

        insert(
            &mut state,
            40,
            (2, &[0, 1, 2], &[0x10, 0x11, 0x22]),
            (&[0, 1], &[0x10, 0x11]),
        );
        insert(
            &mut state,
            50,
            (3, &[0, 1], &[0x10, 0x11]),
            (&[0, 1, 5], &[0x10, 0x11, 0x15]),
        );
        assert_eq!(
            evidence(&state, 0x22).map(|proof| proof.operation_id),
            Some(40)
        );
        assert_eq!(
            evidence(&state, 0x12).map(|proof| proof.operation_id),
            Some(20),
            "an old epoch disk still gets its own removal after later transitions"
        );

        let _pruned = state.metadata_transitions.remove(&20);
        assert_eq!(
            evidence(&state, 0x12),
            None,
            "missing retained evidence keeps the old disk fenced"
        );
        let mut open = state.clone();
        if let Some(record) = open.metadata_transitions.get_mut(&40) {
            record.phase = BootstrapPhase::Authorized;
        }
        assert_eq!(
            evidence(&open, 0x22),
            None,
            "an uncut transition proves no removal"
        );
    }

    #[test]
    fn given_a_removal_answer_when_replayed_to_a_new_restart_challenge_or_another_disk_should_not_verify()
     {
        let auth = ReplicaAuth::new(SECRET_HEX.as_bytes());
        let challenge = |nonce_d: u8, storage_incarnation: u128| Transcript {
            hello_hash: blake3::hash(b"join hello"),
            binary_identity: [7; auth::IDENTITY_LEN],
            placement: LinkPlacement { links: 0, link: 0 },
            cluster_id: CLUSTER,
            dialer_id: JOIN_DIALER_ID,
            acceptor_id: 0,
            nonce_d: [nonce_d; auth::NONCE_LEN],
            nonce_a: [0x55; auth::NONCE_LEN],
            binding: ChannelBinding::Plaintext,
            extension: Some(LinkExtension::Join(JoinHello {
                operation_id: 0,
                storage_incarnation,
            })),
        };
        let answer = b"removed at op 20";
        let boot = challenge(1, 0x12);
        let mac = auth.join_frame_mac(&boot, JoinFrameSender::Seed, answer);

        assert!(auth.verify_join_frame_mac(&boot, JoinFrameSender::Seed, answer, &mac));
        assert!(
            !auth.verify_join_frame_mac(&challenge(2, 0x12), JoinFrameSender::Seed, answer, &mac),
            "a later boot draws a new nonce, so an answer captured earlier is refused"
        );
        assert!(
            !auth.verify_join_frame_mac(&challenge(1, 0x22), JoinFrameSender::Seed, answer, &mac),
            "an answer for one disk never verifies for another"
        );
    }

    fn insert(
        state: &mut ClusterState,
        operation_id: u64,
        (epoch, source, source_disks): (u64, &[u8], &[u128]),
        (target, target_disks): (&[u8], &[u128]),
    ) {
        let stored = |stored_epoch, members: &[u8], disks: &[u128]| StoredConfiguration {
            epoch: stored_epoch,
            members: members.to_vec(),
            incarnations: disks.iter().copied().map(disk).collect(),
        };
        let _previous = state.metadata_transitions.insert(
            operation_id,
            MetadataTransitionRecord {
                operation_id,
                request_id: u128::from(operation_id),
                source: stored(epoch, source, source_disks),
                target: stored(epoch + 1, target, target_disks),
                primary_node: 0,
                staged_nodes: 0,
                phase: BootstrapPhase::Confirmed {
                    cut_op: operation_id + 3,
                    target_view: 1,
                    confirm_op: operation_id + 4,
                },
                created_at_us: 0,
                updated_op: operation_id + 4,
            },
        );
    }

    fn static_members() -> Vec<DirectoryMember> {
        (0..3)
            .map(|slot| DirectoryMember {
                slot,
                storage_incarnation: StorageIncarnation::UNBOUND,
                endpoint: SocketAddr::from(([10, 0, 0, slot], 8071))
                    .try_into()
                    .expect("endpoint"),
            })
            .collect()
    }

    fn disk(incarnation: u128) -> StorageIncarnation {
        StorageIncarnation::from(incarnation)
    }

    /// Shard 0 of a one-node cluster, whose metadata holds no admission.
    fn primary_shard() -> Rc<ServerShard> {
        let bus = Rc::new(IggyMessageBus::new(0));
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata = ServerMetadata::new(
            Some(consensus),
            None,
            None,
            None,
            ServerMuxStateMachine::default(),
            None,
        );
        let config = ServerConfig::default();
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
                size_of_messages_required_to_save: IggyByteSize::from(
                    iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
                ),
                disk_io: config.partition.disk_io,
                validate_checksum: config.partition.validate_checksum,
                segment_size: IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
                preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        Rc::new(ServerShard::without_inbox(
            ShardIdentity::new(0, "join-authority-test".to_owned()),
            Rc::clone(&bus),
            metadata,
            partitions,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus),
        ))
    }
}
