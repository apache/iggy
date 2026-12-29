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

use super::{InvalidPlan, METADATA_NAMESPACE, Maintenance, RollingError, RollingPlan, Survey};
use crate::assessment::{
    DeploymentObservation, GroupEvidence, GroupRevision, SlotHealth, SlotObservation, SlotRole,
};
use crate::cluster_control::{
    ClusterControl, ControlError, ControlFailure, MemberRole, NodeHealth,
};
use crate::ids::{Digest, MetadataPosition, NodeSlot};
use crate::release::{ActivationLevel, ReleaseIdentity};
use crate::supervisor::{
    ExecutorError, ExecutorRefusal, ProcessIdentity, SelectedExecutable, SlotExecutor,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// Read the deployment for planning: members from the metadata primary, the
/// single verified process of each member and the build each one reports.
///
/// # Errors
/// Returns the cluster or executor failure.
pub async fn survey<C: ClusterControl, E: SlotExecutor>(
    cluster: &C,
    executor: &mut E,
) -> Result<Survey, RollingError> {
    for attempt in 0..3 {
        match survey_once(cluster, executor).await {
            Err(RollingError::Cluster(ControlError::RevisionChanged)) if attempt < 2 => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
    Err(ControlError::RevisionChanged.into())
}

async fn survey_once<C: ClusterControl, E: SlotExecutor>(
    cluster: &C,
    executor: &mut E,
) -> Result<Survey, RollingError> {
    let members = cluster.members().await?;
    let lifetime = cluster.lifetime().await?;
    let mut processes = BTreeMap::new();
    let mut releases = BTreeMap::new();
    let mut missing_evidence = BTreeMap::new();
    let mut recovering = BTreeSet::new();
    for member in members
        .members
        .iter()
        .filter(|member| member.role != MemberRole::None)
    {
        let slot = member.slot;
        let occupants = match executor.occupants(slot).await {
            Ok(occupants) => occupants,
            Err(
                error @ ExecutorError::Refused {
                    kind: ExecutorRefusal::ForeignOccupant,
                    ..
                },
            ) => {
                let _old = missing_evidence.insert(
                    slot,
                    ControlError::Evidence(ControlFailure::Supervisor(slot, error.to_string())),
                );
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if let [process] = occupants.as_slice() {
            let _: Option<ProcessIdentity> = processes.insert(slot, *process);
            if let Some(release) = executor.release_of(process).await? {
                let _: Option<ReleaseIdentity> = releases.insert(slot, release);
            }
            let error = if let Err(error) = executor.verify_disk(slot, member.disk).await {
                ControlError::Evidence(ControlFailure::Supervisor(slot, error.to_string()))
            } else if let Err(error) = executor.check_lease(process).await {
                ControlError::Evidence(ControlFailure::Supervisor(slot, error.to_string()))
            } else {
                match cluster
                    .rejoin_evidence(slot, MetadataPosition(0), process.pid.0)
                    .await
                {
                    Ok(proof) if proof.process_id == process.pid.0 => {
                        if !proof.partitions_settled() {
                            let _recovering = recovering.insert(slot);
                        }
                        continue;
                    }
                    Ok(proof) => ControlError::Evidence(ControlFailure::WrongProcess(
                        slot,
                        proof.process_id,
                        process.pid.0,
                    )),
                    Err(error) => error,
                }
            };
            tracing::warn!(slot = slot.0, %error, "Cannot verify the local process and partition gauges");
            let _: Option<ControlError> = missing_evidence.insert(slot, error);
        }
    }
    let partitions = cluster.partition_groups(&members).await?;
    let maintenance = if let Some(operation) = members.active_operation {
        let view = cluster.operation(operation).await?;
        processes
            .get(&view.slot)
            .and_then(|process| Maintenance::observe(&members, &view, process.boot, lifetime))
    } else {
        None
    };
    Ok(Survey {
        maintenance,
        partitions,
        release_state: match cluster.release_state(&members).await {
            Ok(state) => Some(state),
            Err(ControlError::Evidence(ControlFailure::ReleaseState(_))) => None,
            Err(error) => return Err(error.into()),
        },
        lifetime,
        members,
        processes,
        releases,
        missing_evidence,
        recovering,
    })
}

/// The metadata and partition evidence observed before planning a roll.
#[must_use]
pub fn deployment_observation(survey: &Survey) -> DeploymentObservation {
    let racks: BTreeSet<&String> = survey
        .members
        .members
        .iter()
        .filter_map(|member| member.rack.as_ref())
        .collect();
    let rack_index = |rack: &String| {
        racks
            .iter()
            .position(|known| *known == rack)
            .and_then(|index| u32::try_from(index).ok())
    };
    let mut slots = Vec::new();
    let mut voters = BTreeSet::new();
    let mut eligible = BTreeSet::new();
    for member in survey
        .members
        .members
        .iter()
        .filter(|member| member.role != MemberRole::None)
    {
        let role = match member.role {
            MemberRole::Learner => SlotRole::Learner,
            MemberRole::Voter | MemberRole::None => SlotRole::Voter,
        };
        let process = survey.processes.get(&member.slot);
        let health = match (process, member.health) {
            (None, _) | (Some(_), NodeHealth::Unreachable) => SlotHealth::Unreachable,
            (Some(_), _) if survey.missing_evidence.contains_key(&member.slot) => {
                SlotHealth::Unknown
            }
            (Some(_), _) if survey.recovering.contains(&member.slot) => SlotHealth::Recovering,
            (Some(_), NodeHealth::Ready) => SlotHealth::Ready,
            (Some(_), NodeHealth::Reachable) => SlotHealth::Recovering,
            (Some(_), NodeHealth::Unknown) => SlotHealth::Unknown,
        };
        if member.role == MemberRole::Voter {
            let _: bool = voters.insert(member.slot);
            if health == SlotHealth::Ready {
                let _: bool = eligible.insert(member.slot);
            }
        }
        slots.push(SlotObservation {
            slot: member.slot,
            disk: member.disk,
            release: survey
                .releases
                .get(&member.slot)
                .map(|release| release.key.clone()),
            executable: process.map_or(Digest([0; 32]), |process| process.executable),
            configuration: process.map_or(Digest([0; 32]), |process| process.configuration),
            role,
            rack: member.rack.as_ref().and_then(rack_index),
            health,
        });
    }
    let revision = GroupRevision {
        created_revision: 0,
        configuration_epoch: survey.members.configuration_epoch,
    };
    DeploymentObservation {
        activation_level: survey
            .release_state
            .map_or(ActivationLevel(0), |state| state.activation_level),
        pending_activation: survey
            .release_state
            .and_then(|state| state.pending_activation),
        replica_auth: survey.release_state.is_some_and(|state| state.replica_auth),
        lifetime: survey.lifetime,
        slots,
        committed_groups: std::iter::once((METADATA_NAMESPACE, revision))
            .chain(
                survey
                    .partitions
                    .iter()
                    .map(|group| (group.namespace, group.revision)),
            )
            .collect(),
        groups: std::iter::once(GroupEvidence {
            namespace: METADATA_NAMESPACE,
            revision,
            voters,
            eligible,
            unobserved: survey.missing_evidence.keys().copied().collect(),
            busy: None,
        })
        .chain(survey.partitions.iter().cloned())
        .collect(),
        pending_operations: survey.pending_operations(),
        volumes: Vec::new(),
        recovery_point: None,
    }
}

/// A rolling plan from `survey` to `target`. Without an explicit `order` the
/// followers go first in slot order and the metadata primary last.
///
/// # Errors
/// Returns [`RollingError::InvalidPlan`] when a member has no single verified
/// process or the slots run different builds.
pub fn rolling_plan(
    survey: &Survey,
    target: SelectedExecutable,
    order: Option<Vec<NodeSlot>>,
) -> Result<RollingPlan, RollingError> {
    let members: Vec<_> = survey
        .members
        .members
        .iter()
        .filter(|member| member.role != MemberRole::None)
        .collect();
    if let Some((slot, error)) = survey.missing_evidence.first_key_value() {
        return Err(InvalidPlan::MissingEvidence(*slot, error.clone()).into());
    }
    if let Some(member) = members
        .iter()
        .find(|member| !survey.releases.contains_key(&member.slot))
    {
        return Err(InvalidPlan::UnknownBuild(member.slot).into());
    }
    let order = order.unwrap_or_else(|| {
        let mut slots: Vec<NodeSlot> = members.iter().map(|member| member.slot).collect();
        slots.sort_by_key(|slot| (*slot == survey.members.observer, *slot));
        slots
    });
    survey.check_target(&target)?;
    let mut sources = survey.releases.values().map(|release| &release.key);
    let source = sources.next().ok_or(InvalidPlan::MixedSource)?;
    if sources.any(|key| key != source) {
        return Err(InvalidPlan::MixedSource.into());
    }
    let plan = RollingPlan {
        selection_epoch: None,
        release_state: survey.release_state.ok_or(ControlError::Evidence(
            ControlFailure::ReleaseState(survey.members.observer),
        ))?,
        id: None,
        lifetime: Some(survey.lifetime),
        source: source.clone(),
        target,
        voters: members
            .iter()
            .filter(|member| member.role == MemberRole::Voter)
            .map(|member| member.slot)
            .collect(),
        disks: members
            .iter()
            .map(|member| (member.slot, member.disk))
            .collect(),
        processes: survey.processes.clone(),
        order,
    };
    validate(&plan)?;
    Ok(plan)
}

pub(super) fn validate(plan: &RollingPlan) -> Result<(), RollingError> {
    if plan.lifetime.is_none() {
        return Err(InvalidPlan::MissingLifetime.into());
    }
    let unique: BTreeSet<&NodeSlot> = plan.order.iter().collect();
    if unique.len() != plan.order.len() || plan.order.is_empty() || unique.len() != plan.disks.len()
    {
        return Err(InvalidPlan::IncompleteOrder.into());
    }
    for slot in &plan.order {
        if plan.source == plan.target.identity.key
            && plan
                .processes
                .get(slot)
                .is_some_and(|process| process.executable != plan.target.digest)
        {
            return Err(InvalidPlan::DifferentExecutable(*slot).into());
        }
        if plan.disks.get(slot).is_none_or(|disk| disk.0 == 0) || !plan.processes.contains_key(slot)
        {
            return Err(InvalidPlan::UnverifiedSlot(*slot).into());
        }
    }
    if let Some(voter) = plan.voters.iter().find(|voter| !plan.order.contains(voter)) {
        return Err(InvalidPlan::MissingVoter(*voter).into());
    }
    Ok(())
}
