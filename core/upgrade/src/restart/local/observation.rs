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

use super::{
    ClusterLifetime, DeploymentObservation, LocalRestartExecutor, NodeSlot, PinnedBuild,
    PlannedSlot, RestartError, launch_config, read_root_identity, resolve_environment, unavailable,
};
use crate::assessment::{GroupEvidence, GroupRevision};
use crate::cluster_control::{
    ClusterControl, ControlError, MemberRole, MembersView, ReleaseState, SdkClusterControl,
};
use crate::ids::GroupNamespace;
use crate::release::ActivationLevel;
use crate::rolling::{Survey, deployment_observation};
use futures_util::{StreamExt, stream};
use iggy::binary::BinaryTransport;
use iggy::prelude::{
    Identifier, PageQuery, Partition, PartitionClient, StreamClient, SystemClient, TcpClient,
    TopicClient,
};
use iggy_binary_protocol::codes::{GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE};
use iggy_binary_protocol::namespace::{
    MAX_PARTITIONS, MAX_STREAMS, MAX_TOPICS, STREAM_SHIFT, TOPIC_SHIFT,
};
use iggy_binary_protocol::requests::messages::GetPartitionRouteRequest;
use iggy_binary_protocol::responses::messages::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_binary_protocol::version::PLACEMENT_STATUS_PROTOCOL;
use iggy_binary_protocol::{WireDecode, WireEncode, WireIdentifier};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const ROUTE_READS: usize = 4;
/// The first replica wire revision whose servers report their release state,
/// first released in server 0.10.1-edge.11.
const RELEASE_STATE_WIRE: u32 = 18;
type RouteSessions = BTreeMap<NodeSlot, Arc<TcpClient>>;

impl LocalRestartExecutor {
    pub(super) async fn observe_cluster(
        &self,
        lifetime: ClusterLifetime,
        slots: &BTreeMap<NodeSlot, PlannedSlot>,
        source: &PinnedBuild,
    ) -> Result<DeploymentObservation, RestartError> {
        let control = SdkClusterControl::new(
            self.settings.endpoints.clone(),
            self.settings.credentials.clone(),
            self.settings.call_timeout,
        )?;
        if control.lifetime().await? != lifetime {
            return Err(RestartError::InvalidPlan("the cluster lifetime changed"));
        }
        let members = control.members().await?;
        let unbound = unbound_static_roster(source, &members);
        validate_members(&members, slots, unbound)?;
        let endpoint = self
            .settings
            .endpoints
            .iter()
            .find(|endpoint| endpoint.slot == members.observer)
            .ok_or(RestartError::InvalidPlan(
                "missing metadata primary endpoint",
            ))?;
        let session = control.session(endpoint).await?;
        let raw = control.read_members(&session).await?;
        if MembersView::from(&raw) != members
            || slots
                .values()
                .any(|slot| slot.root.cluster != raw.cluster_id)
        {
            return Err(RestartError::InvalidPlan(
                "the cluster membership or disk cluster identity changed",
            ));
        }
        let release_state = if unbound {
            self.unbound_release_state()?
        } else {
            control.release_state(&members).await?
        };
        let mut survey = Survey {
            maintenance: None,
            partitions: vec![],
            release_state: Some(release_state),
            lifetime,
            members,
            processes: BTreeMap::new(),
            releases: BTreeMap::new(),
            missing_evidence: BTreeMap::new(),
            recovering: BTreeSet::new(),
        };
        let floor = control.applied_position(survey.members.observer).await?;
        for (slot, planned) in slots {
            let process = planned.process.ok_or_else(|| RestartError::Slot {
                slot: *slot,
                path: planned.data_directory.clone(),
                reason: "a restart needs a running process on every slot",
            })?;
            if process.slot != *slot
                || process.configuration != planned.source_configuration
                || process.executable != source.digest
                || self.control.occupants(*slot)?.as_slice() != [process]
                || read_root_identity(&planned.data_directory)? != planned.root
            {
                return Err(
                    unavailable(format!("the launch, process or disk of {slot} changed")).into(),
                );
            }
            let proof = control.rejoin_evidence(*slot, floor, process.pid.0).await?;
            if !proof.partitions_settled() {
                let _recovering = survey.recovering.insert(*slot);
            }
            let _running = survey.processes.insert(*slot, process);
            let _release = survey.releases.insert(*slot, source.identity.clone());
        }
        let mut observation = deployment_observation(&survey);
        if unbound {
            tracing::warn!(
                "This historical static roster has no bound disk IDs. The restart uses verified local storage identities and process lifetimes."
            );
            for row in &mut observation.slots {
                row.disk = slots[&row.slot].root.disk;
            }
        }
        let epoch_routes = source.identity.protocol.maximum >= PLACEMENT_STATUS_PROTOCOL;
        let routes = self.route_sessions(&control, slots).await?;
        let inventory = partition_reports(&control, &session, &routes, epoch_routes).await?;
        for entry in &inventory {
            let _previous = observation
                .committed_groups
                .insert(entry.group.namespace, entry.group.revision);
        }
        let reports = partition_reports(&control, &session, &routes, epoch_routes).await?;
        let confirmed = control.members().await?;
        if reports != inventory || confirmed != survey.members {
            return Err(RestartError::InvalidPlan(
                "membership, placement or readiness changed during assessment",
            ));
        }
        observation
            .groups
            .extend(reports.into_iter().map(|entry| entry.group));
        Ok(observation)
    }

    async fn route_sessions(
        &self,
        control: &SdkClusterControl,
        slots: &BTreeMap<NodeSlot, PlannedSlot>,
    ) -> Result<RouteSessions, RestartError> {
        let mut routes = RouteSessions::new();
        for endpoint in &self.settings.endpoints {
            if slots.contains_key(&endpoint.slot) {
                let _previous = routes.insert(endpoint.slot, control.session(endpoint).await?);
            }
        }
        Ok(routes)
    }

    /// The release state on the metadata primary of the running slots.
    pub(super) async fn live_release_state(
        &self,
        lifetime: ClusterLifetime,
        source: &PinnedBuild,
    ) -> Result<ReleaseState, RestartError> {
        let control = SdkClusterControl::new(
            self.settings.endpoints.clone(),
            self.settings.credentials.clone(),
            self.settings.call_timeout,
        )?;
        if control.lifetime().await? != lifetime {
            return Err(RestartError::InvalidPlan("the cluster lifetime changed"));
        }
        let members = control.members().await?;
        if unbound_static_roster(source, &members) {
            return self.unbound_release_state();
        }
        Ok(control.release_state(&members).await?)
    }

    fn unbound_release_state(&self) -> Result<ReleaseState, RestartError> {
        // These builds cannot activate until the static voters bind their disks.
        let mut auth = None;
        for mut launch in self.settings.launches.clone() {
            resolve_environment(&mut launch)?;
            let config = launch_config(&launch)?;
            let enabled = match launch.environment.get("IGGY_CLUSTER_AUTH_ENABLED") {
                Some(value) => value.parse::<bool>().map_err(|_| {
                    RestartError::InvalidPlan("invalid replica authentication setting")
                })?,
                None => config
                    .get("cluster")
                    .and_then(|cluster| cluster.get("auth"))
                    .and_then(|section| section.get("enabled"))
                    .and_then(toml::Value::as_bool)
                    .ok_or(RestartError::InvalidPlan(
                        "unknown replica authentication setting",
                    ))?,
            };
            if auth.replace(enabled).is_some_and(|other| other != enabled) {
                return Err(RestartError::InvalidPlan(
                    "replica authentication differs across slots",
                ));
            }
        }
        Ok(ReleaseState {
            activation_level: ActivationLevel(1),
            pending_activation: None,
            replica_auth: auth.ok_or(RestartError::InvalidPlan("no configured slots"))?,
        })
    }
}

/// The release state a started set of `build` reports, `None` for a build
/// before [`RELEASE_STATE_WIRE`], whose servers send none.
pub(super) async fn set_release_state(
    control: &impl ClusterControl,
    build: &PinnedBuild,
    members: &MembersView,
) -> Result<Option<ReleaseState>, ControlError> {
    if !reports_release_state(build) {
        return Ok(None);
    }
    control.release_state(members).await.map(Some)
}

/// Whether servers of `build` send the activation level, pending activation
/// and replica authentication headers with their local membership. An older
/// build can run with bound disks, so the roster cannot tell it apart.
const fn reports_release_state(build: &PinnedBuild) -> bool {
    build.identity.key.wire.0 >= RELEASE_STATE_WIRE
}

fn unbound_static_roster(source: &PinnedBuild, members: &MembersView) -> bool {
    source.proof == super::IdentityProof::Declared
        && source.identity.key.wire.0 <= 16
        && crate::catalog::historical_identities()
            .is_ok_and(|known| known.contains(&source.identity))
        && members
            .members
            .iter()
            .all(|member| member.role == MemberRole::Voter && member.disk.0 == 0)
}

fn validate_members(
    members: &MembersView,
    slots: &BTreeMap<NodeSlot, PlannedSlot>,
    unbound: bool,
) -> Result<(), RestartError> {
    let mut seen = BTreeSet::new();
    if !members.primary
        || !members
            .members
            .iter()
            .any(|member| member.slot == members.observer && member.role == MemberRole::Voter)
    {
        return Err(RestartError::InvalidPlan(
            "restart evidence must come from the current metadata primary",
        ));
    }
    for member in &members.members {
        if !seen.insert(member.slot) {
            return Err(RestartError::InvalidPlan(
                "duplicate slot in the membership report",
            ));
        }
        match (member.role, slots.get(&member.slot)) {
            (MemberRole::None, None) => {}
            (MemberRole::Voter | MemberRole::Learner, Some(planned))
                if planned.root.node == member.slot.0
                    && (planned.root.disk == member.disk || unbound)
                    && planned.root.disk.0 != 0 => {}
            _ => {
                return Err(unavailable(format!(
                    "{} differs between the committed membership and the local slots",
                    member.slot
                ))
                .into());
            }
        }
    }
    if slots.keys().any(|slot| !seen.contains(slot)) {
        return Err(RestartError::InvalidPlan(
            "the deployment contains an unassigned slot",
        ));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Report {
    group: GroupEvidence,
    view: u32,
    primary: NodeSlot,
}

pub async fn rolling_inventory(
    control: &SdkClusterControl,
    members: &MembersView,
    endpoints: &[crate::cluster_control::ClusterEndpoint],
) -> Result<Vec<GroupEvidence>, ControlError> {
    let mut routes = RouteSessions::new();
    for endpoint in endpoints.iter().filter(|endpoint| {
        members
            .members
            .iter()
            .any(|entry| entry.slot == endpoint.slot && entry.role == MemberRole::Voter)
    }) {
        let _prior = routes.insert(endpoint.slot, control.session(endpoint).await?);
    }
    let session = routes.get(&members.observer).ok_or(ControlError::Evidence(
        crate::cluster_control::ControlFailure::NoEndpoint,
    ))?;
    let read = async || {
        partition_reports(control, session, &routes, true)
            .await
            .map_err(|error| {
                if let RestartError::Request(reason) = error {
                    return reason;
                }
                ControlError::Evidence(crate::cluster_control::ControlFailure::Supervisor(
                    members.observer,
                    error.to_string(),
                ))
            })
    };
    let first = read().await?;
    if first != read().await? || control.members().await? != *members {
        return Err(ControlError::RevisionChanged);
    }
    Ok(first.into_iter().map(|report| report.group).collect())
}

async fn partition_reports(
    control: &SdkClusterControl,
    session: &TcpClient,
    routes: &RouteSessions,
    epoch_routes: bool,
) -> Result<Vec<Report>, RestartError> {
    let stats = control.bounded(session.get_stats()).await?;
    let streams = control.bounded(session.get_streams()).await?;
    let mut seen_streams = BTreeSet::new();
    let mut seen_topics = BTreeSet::new();
    let mut groups = BTreeMap::new();
    for stream in streams {
        if !seen_streams.insert(stream.id) {
            return Err(RestartError::InvalidPlan(
                "duplicate stream in restart inventory",
            ));
        }
        let stream_id = Identifier::numeric(stream.id).map_err(ControlError::from)?;
        let topics = control.bounded(session.get_topics(&stream_id)).await?;
        if topics.len() != stream.topics_count as usize {
            return Err(RestartError::InvalidPlan("incomplete topic inventory"));
        }
        for topic in topics {
            if !seen_topics.insert((stream.id, topic.id)) {
                return Err(RestartError::InvalidPlan(
                    "duplicate topic in restart inventory",
                ));
            }
            let topic_id = Identifier::numeric(topic.id).map_err(ControlError::from)?;
            let partitions = control
                .bounded(PageQuery::whole_list().read_to_end(async |query| {
                    session
                        .get_partitions_page(&stream_id, &topic_id, &query)
                        .await
                }))
                .await?;
            if partitions.len() != topic.partitions_count as usize {
                return Err(RestartError::InvalidPlan("incomplete partition inventory"));
            }
            for partition in partitions {
                let entry = report(
                    control,
                    routes,
                    stream.id,
                    topic.id,
                    topic.partitions_count,
                    &partition,
                    epoch_routes,
                )
                .await?;
                if groups.insert(entry.group.namespace, entry).is_some() {
                    return Err(RestartError::InvalidPlan(
                        "duplicate partition in restart inventory",
                    ));
                }
            }
        }
    }
    if (seen_streams.len(), seen_topics.len(), groups.len())
        != (
            stats.streams_count as usize,
            stats.topics_count as usize,
            stats.partitions_count as usize,
        )
    {
        return Err(RestartError::InvalidPlan(
            "restart inventory does not cover the cluster's streams, topics and partitions",
        ));
    }
    Ok(groups.into_values().collect())
}

async fn report(
    control: &SdkClusterControl,
    routes: &RouteSessions,
    stream: u32,
    topic: u32,
    count: u32,
    partition: &Partition,
    epoch_routes: bool,
) -> Result<Report, RestartError> {
    if stream as usize >= MAX_STREAMS
        || topic as usize >= MAX_TOPICS
        || partition.id as usize >= MAX_PARTITIONS
    {
        return Err(RestartError::InvalidPlan("invalid partition namespace"));
    }
    let namespace = GroupNamespace(
        (u64::from(stream) << STREAM_SHIFT)
            | (u64::from(topic) << TOPIC_SHIFT)
            | u64::from(partition.id),
    );
    let voters: BTreeSet<_> = partition.members.iter().copied().map(NodeSlot).collect();
    let eligible: BTreeSet<_> = partition
        .in_sync_members
        .iter()
        .copied()
        .map(NodeSlot)
        .collect();
    if voters.len() != partition.members.len()
        || eligible.len() != partition.in_sync_members.len()
        || !eligible.is_subset(&voters)
    {
        return Err(RestartError::InvalidPlan(
            "inconsistent partition membership",
        ));
    }
    let request = GetPartitionRouteRequest {
        stream_id: WireIdentifier::Numeric(stream),
        topic_id: WireIdentifier::Numeric(topic),
        partition_id: partition.id,
    }
    .to_bytes();
    let code = if epoch_routes {
        GET_PARTITION_EPOCH_ROUTE_CODE
    } else {
        GET_PARTITION_ROUTE_CODE
    };
    let mut replies = stream::iter(voters.iter().copied())
        .map(|slot| {
            let request = request.clone();
            async move {
                let session = routes.get(&slot).ok_or(RestartError::InvalidPlan(
                    "missing endpoint for a partition voter",
                ))?;
                control
                    .bounded(session.send_raw_to_replica(code, request, slot.0))
                    .await
                    .map_err(RestartError::from)
            }
        })
        .buffered(ROUTE_READS);
    let mut agreed = None;
    while let Some(reply) = replies.next().await {
        let bytes = reply?;
        let route = if epoch_routes {
            PartitionEpochRouteResponse::decode_from(&bytes)
        } else {
            PartitionRouteResponse::decode_from(&bytes).map(PartitionEpochRouteResponse::from)
        }
        .map_err(|_| RestartError::InvalidPlan("invalid replica route report"))?;
        let evidence = (route.configuration_epoch, route.view, route.primary_replica);
        if route.incarnation == 0 || !voters.contains(&NodeSlot(route.primary_replica)) {
            return Err(RestartError::InvalidPlan(
                "invalid route incarnation or primary",
            ));
        }
        if route.incarnation != partition.context.incarnation
            || route.metadata_op < partition.context.metadata_op
            || route.partitions_count != count
            || agreed
                .replace(evidence)
                .is_some_and(|known| known != evidence)
        {
            return Err(ControlError::RevisionChanged.into());
        }
    }
    drop(replies);
    let (configuration_epoch, view, primary) = agreed.ok_or(RestartError::InvalidPlan(
        "a partition has no assigned replicas",
    ))?;
    Ok(Report {
        view,
        primary: NodeSlot(primary),
        group: GroupEvidence {
            namespace,
            revision: GroupRevision {
                created_revision: partition.context.incarnation,
                configuration_epoch,
            },
            voters,
            eligible,
            unobserved: BTreeSet::new(),
            busy: None,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::historical_identities;
    use crate::cluster_control::fake::FakeWorld;
    use crate::ids::{Digest, DiskIncarnation};
    use crate::restart::IdentityProof;

    #[tokio::test]
    async fn given_an_unbound_roster_when_assessing_should_only_exempt_declared_historical_voters()
    {
        let digest = Digest::of(b"historical");
        let world = FakeWorld::new(3, digest, BTreeMap::new());
        let mut members = world.members().await.unwrap();
        for member in &mut members.members {
            member.disk = DiskIncarnation(0);
        }
        let historical = |wire| {
            historical_identities()
                .unwrap()
                .into_iter()
                .find(|identity| identity.key.wire.0 == wire)
                .unwrap()
        };
        let mut build = PinnedBuild {
            executable: "/iggy-server".into(),
            digest,
            identity: historical(17),
            proof: IdentityProof::Declared,
            configuration: None,
        };
        assert!(!unbound_static_roster(&build, &members));
        build.identity = historical(16);
        assert!(unbound_static_roster(&build, &members));
        build.proof = IdentityProof::Reported;
        assert!(!unbound_static_roster(&build, &members));
        build.proof = IdentityProof::Declared;
        build.identity.key.server.patch += 1;
        assert!(!unbound_static_roster(&build, &members));
        build.identity = historical(16);
        members.members[1].role = MemberRole::Learner;
        assert!(!unbound_static_roster(&build, &members));
        members.members[1].role = MemberRole::Voter;
        members.members[1].disk = DiskIncarnation(2);
        assert!(!unbound_static_roster(&build, &members));
    }
}
