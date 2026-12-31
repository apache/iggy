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

use crate::ids::{
    ClusterLifetime, Digest, DiskIncarnation, GroupNamespace, MetadataPosition, NodeSlot,
};
use crate::matrix::{DeploymentProfile, Route, RouteSearch, StepMode, SupportMatrix};
use crate::release::{ActivationLevel, ReleaseKey};
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufWriter, Write};

/// The role a slot holds in the metadata group.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum SlotRole {
    /// A metadata voter.
    Voter,
    /// A bound learner that follows metadata without voting.
    Learner,
    /// A voter the committed membership removes.
    Retiring,
}

/// What the observer saw of a slot during this round. Never part of the digest.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum SlotHealth {
    /// Answered fresh and ready, with storage verified.
    Ready,
    /// Answered, still recovering or verifying storage.
    Recovering,
    /// Did not answer within the round.
    Unreachable,
    /// No fresh evidence either way.
    Unknown,
}

/// One slot of the deployment as the assessment sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotObservation {
    /// The slot.
    pub slot: NodeSlot,
    /// The disk bound to the slot.
    pub disk: DiskIncarnation,
    /// The build line, absent when the running executable cannot report its identity.
    pub release: Option<ReleaseKey>,
    /// The digest of the running executable.
    pub executable: Digest,
    /// The digest of the effective configuration, overrides included.
    pub configuration: Digest,
    /// The role of the slot.
    pub role: SlotRole,
    /// The rack of the slot, when configured.
    pub rack: Option<u32>,
    /// What the observer saw this round.
    pub health: SlotHealth,
}

/// The incarnation and configuration of one replicated group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupRevision {
    /// Metadata creation revision, zero only for the metadata group.
    pub created_revision: u64,
    /// Epoch of the voter configuration.
    pub configuration_epoch: u64,
}

/// One replicated group with its voters and the copies fresh evidence shows eligible.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupEvidence {
    /// The group, the metadata group included.
    pub namespace: GroupNamespace,
    /// The revision this report describes.
    #[serde(flatten)]
    pub revision: GroupRevision,
    /// The voters of the committed configuration.
    pub voters: BTreeSet<NodeSlot>,
    /// Voters whose copy is loaded, trusted and in sync this round.
    pub eligible: BTreeSet<NodeSlot>,
    /// Voters whose copy could not be sampled. Node outages are reported once per slot.
    pub unobserved: BTreeSet<NodeSlot>,
    /// An operation that holds the group, such as a move.
    pub busy: Option<String>,
}

/// One volume and what the route needs on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeCapacity {
    /// All slots that use this volume, including shared backup volumes.
    pub slots: BTreeSet<NodeSlot>,
    /// The observed filesystem identifier, such as `st_dev` on the supervisor host.
    pub filesystem: u64,
    /// The mount point or device of the volume.
    pub volume: String,
    /// Bytes available now, after earlier reservations.
    pub available: u64,
    /// Additional bytes the route needs at its peak on this volume.
    pub required: u64,
    /// Bytes kept free for recovery and decisions.
    pub reserve: u64,
}

/// A coordinated backup verified by the caller.
///
/// The assessment binds the backup to the cluster lifetime and each slot's disk. The caller must also verify the metadata history, build compatibility and any object-store roots at the same recovery point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryPoint {
    /// The label of the coordinated backup.
    pub label: String,
    /// The metadata position the backup ends at.
    pub metadata: MetadataPosition,
    /// The cluster lifetime from the backup.
    pub lifetime: ClusterLifetime,
    /// The exact storage incarnation saved for each slot.
    pub disks: BTreeMap<NodeSlot, DiskIncarnation>,
}

/// What the deployment looked like when the assessment ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentObservation {
    /// The metadata log lifetime.
    pub lifetime: ClusterLifetime,
    /// The release level published in committed metadata.
    pub activation_level: ActivationLevel,
    /// The target of an active request in committed metadata, if present.
    pub pending_activation: Option<ActivationLevel>,
    /// Whether replica authentication is enabled across the observed deployment.
    pub replica_auth: bool,
    /// Every slot, voters and learners.
    pub slots: Vec<SlotObservation>,
    /// The revision of every committed group, independent of the sampled reports.
    pub committed_groups: BTreeMap<GroupNamespace, GroupRevision>,
    /// Evidence for every committed group, including metadata. Omitting a group blocks execution.
    pub groups: Vec<GroupEvidence>,
    /// Membership, placement or activation work still running.
    pub pending_operations: Vec<String>,
    /// The volumes the route writes to.
    pub volumes: Vec<VolumeCapacity>,
    /// The newest verified recovery point.
    pub recovery_point: Option<RecoveryPoint>,
}

/// How processes and volumes are controlled, as the operator proves it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Supervision {
    /// The local supervisor holds every process start and volume exclusively.
    ExclusiveLocal,
    /// An external system starts processes, so automatic execution is refused.
    External,
}

/// The operator's proof of control over the deployment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlProof {
    /// Who starts the processes.
    pub supervision: Supervision,
    /// Whether every competing restart policy is disabled.
    pub restart_policies_disabled: bool,
}

/// What blocks the plan.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum BlockerKind {
    /// No route reaches the target.
    NoRoute,
    /// A running executable reports no build identity.
    UnknownBuild,
    /// The slots run different build lines.
    MixedSource,
    /// A slot runs a different executable from its peers on the same build line.
    ArtifactDrift,
    /// A slot is not ready.
    UnhealthySlot,
    /// The observation lacks a required group, slot or volume binding.
    IncompleteObservation,
    /// One or more voters cannot serve their copy.
    GroupDegraded,
    /// A group has fewer than three voters, so one stop loses its quorum or its only copy.
    GroupTooSmall,
    /// Stopping a slot loses the rack spread of a group.
    RackLoss,
    /// An operation still holds the deployment or a group.
    PendingOperation,
    /// No verified recovery point covers every slot.
    NoRecoveryPoint,
    /// A volume lacks the space the route needs.
    InsufficientCapacity,
    /// The local supervisor does not hold exclusive control.
    NoExclusiveControl,
    /// Feasible routes trade a shorter interruption for a weaker way back.
    RouteChoiceRequired,
}

/// Who can clear a blocker.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum BlockerOwner {
    /// The operator acts.
    Operator,
    /// The cluster finishes or recovers on its own.
    Cluster,
}

/// The next legal action that clears a blocker.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum NextAction {
    /// Pick another target or accept another mode.
    ChooseAnotherRoute,
    /// Bring every slot to the same build line first.
    UnifySource,
    /// Repeat the observation with complete evidence.
    ObserveAgain,
    /// Restore the slot or the copy, then reassess.
    RestoreHealth,
    /// Wait for the cluster to finish recovering, then reassess.
    AwaitRecovery,
    /// Raise the replication factor or move the group first.
    ReplaceGroup,
    /// Finish or cancel the operation.
    FinishOperation,
    /// Take and verify a coordinated backup.
    TakeBackup,
    /// Free or add space on the volume.
    FreeSpace,
    /// Run the supervisor with exclusive control and disable restart policies.
    AcquireControl,
    /// Narrow the accepted modes to the trade the operator accepts.
    NarrowModes,
}

/// One reason the plan cannot run, with its owner and next action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocker {
    /// What blocks.
    pub kind: BlockerKind,
    /// Who can clear it.
    pub owner: BlockerOwner,
    /// The slot, group or volume it names.
    pub subject: String,
    /// The next legal action.
    pub next_action: NextAction,
}

/// What the operator asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssessmentRequest {
    /// The build line to reach.
    pub target: ReleaseKey,
    /// The facts and accepted modes of the deployment.
    pub profile: DeploymentProfile,
}

/// The read-only answer: routes, the selected one, blockers and the digest of the inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assessment {
    /// The build line every slot runs, when they agree.
    pub source: Option<ReleaseKey>,
    /// Every route the matrix offers, feasible or refused with a reason.
    pub routes: RouteSearch,
    /// The shortest feasible route that minimizes both interruption and rollback cost.
    pub selected: Option<Route>,
    /// What blocks the selected route on this deployment.
    pub blockers: Vec<Blocker>,
    /// The digest of the immutable inputs. Execution refuses another digest.
    pub digest: Digest,
}

/// An assessment whose inputs changed since it was taken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the deployment changed since the assessment ({planned} became {current}), assess again")]
pub struct AssessmentDrift {
    /// The digest the plan was taken with.
    pub planned: Digest,
    /// The digest of the inputs now.
    pub current: Digest,
}

impl Assessment {
    /// Whether the selected route may start now.
    #[must_use]
    pub const fn is_executable(&self) -> bool {
        self.selected.is_some() && self.blockers.is_empty()
    }

    /// Refuse to act when `current` came from changed inputs.
    ///
    /// Before dispatch, also require [`Self::is_executable`] on the current assessment. Health can change independently of the plan digest.
    ///
    /// # Errors
    /// Returns [`AssessmentDrift`] when the digests differ.
    pub fn verify_unchanged(&self, current: &Self) -> Result<(), AssessmentDrift> {
        if self.digest == current.digest {
            Ok(())
        } else {
            Err(AssessmentDrift {
                planned: self.digest,
                current: current.digest,
            })
        }
    }

    /// A short explanation for an operator, without private provenance.
    #[must_use]
    pub fn explain(&self) -> String {
        let mut lines = vec![self.source.as_ref().map_or_else(
            || "Source: no single verified build.".to_owned(),
            |source| format!("Source: {source}."),
        )];
        for route in &self.routes.feasible {
            lines.push(format!("Feasible: {route}."));
        }
        for refused in &self.routes.refused {
            let steps = refused
                .steps
                .iter()
                .map(|(from, to, mode)| format!("{from} to {to} by {mode}"))
                .collect::<Vec<_>>()
                .join(", then ");
            if steps.is_empty() {
                lines.push(format!("Refused: {}.", refused.reason));
            } else {
                lines.push(format!("Refused: {steps}: {}.", refused.reason));
            }
        }
        lines.push(self.selected.as_ref().map_or_else(
            || "Selected: none.".to_owned(),
            |route| format!("Selected: {route}."),
        ));
        for blocker in &self.blockers {
            lines.push(format!(
                "Blocked by {} on {}, owner {}, next {}.",
                blocker.kind, blocker.subject, blocker.owner, blocker.next_action
            ));
        }
        lines.push(format!("Digest {}.", self.digest));
        lines.join("\n")
    }
}

/// Duplicate observations or an input encoding failure.
#[derive(Debug, thiserror::Error)]
pub enum AssessmentError {
    /// Each slot may occur only once in the observation.
    #[error("duplicate {0}")]
    DuplicateSlot(NodeSlot),
    /// Each group must have a single set of observed voters.
    #[error("duplicate {0}")]
    DuplicateGroup(GroupNamespace),
    /// Each physical volume must supply one combined capacity record.
    #[error("duplicate capacity record for {0}")]
    DuplicateVolume(String),
    /// The canonical input encoding failed.
    #[error("cannot encode the assessment inputs: {0}")]
    Encoding(#[from] serde_json::Error),
}

/// Assess `request` against `observation` under `control` without changing anything.
///
/// # Errors
/// Returns [`AssessmentError`] for duplicate slots, groups or volumes, or if digest encoding fails.
pub fn assess(
    matrix: &SupportMatrix,
    request: &AssessmentRequest,
    observation: &DeploymentObservation,
    control: &ControlProof,
) -> Result<Assessment, AssessmentError> {
    let digest = input_digest(matrix, request, observation, control)?;
    let mut blockers = Vec::new();
    let mut releases = observation
        .slots
        .iter()
        .filter_map(|slot| slot.release.as_ref());
    let source = releases.next();
    for slot in &observation.slots {
        if slot.release.is_some() {
            continue;
        }
        if slot.health == SlotHealth::Unreachable {
            blockers.push(Blocker {
                kind: BlockerKind::UnhealthySlot,
                owner: BlockerOwner::Operator,
                subject: slot.slot.to_string(),
                next_action: NextAction::RestoreHealth,
            });
        } else {
            blockers.push(Blocker {
                kind: BlockerKind::UnknownBuild,
                owner: BlockerOwner::Operator,
                subject: format!("{} (missing --build-identity)", slot.slot),
                next_action: NextAction::UnifySource,
            });
        }
    }
    if observation.slots.is_empty() {
        blockers.push(Blocker {
            kind: BlockerKind::IncompleteObservation,
            owner: BlockerOwner::Operator,
            subject: "deployment".to_owned(),
            next_action: NextAction::ObserveAgain,
        });
    } else if releases.any(|release| Some(release) != source) {
        blockers.push(Blocker {
            kind: BlockerKind::MixedSource,
            owner: BlockerOwner::Operator,
            subject: "deployment".to_owned(),
            next_action: NextAction::UnifySource,
        });
    }
    let Some(source_key) = source.filter(|_| blockers.is_empty()) else {
        return Ok(Assessment {
            source: None,
            routes: RouteSearch {
                feasible: Vec::new(),
                refused: Vec::new(),
            },
            selected: None,
            blockers,
            digest,
        });
    };
    release_blockers(request, observation, &mut blockers);
    let profile = DeploymentProfile {
        activation_level: observation.activation_level,
        replica_auth: observation.replica_auth,
        ..request.profile.clone()
    };
    let routes = matrix.routes(source_key, &request.target, &profile);
    let selected = match preferred_route(&routes) {
        Preference::None => {
            blockers.push(Blocker {
                kind: BlockerKind::NoRoute,
                owner: BlockerOwner::Operator,
                subject: request.target.to_string(),
                next_action: NextAction::ChooseAnotherRoute,
            });
            None
        }
        Preference::Tradeoff => {
            blockers.push(Blocker {
                kind: BlockerKind::RouteChoiceRequired,
                owner: BlockerOwner::Operator,
                subject: request.target.to_string(),
                next_action: NextAction::NarrowModes,
            });
            None
        }
        Preference::Route(route) => {
            deployment_blockers(&route, observation, control, &mut blockers);
            Some(route)
        }
    };
    Ok(Assessment {
        source: Some(source_key.clone()),
        routes,
        selected,
        blockers,
        digest,
    })
}

fn release_blockers(
    request: &AssessmentRequest,
    observation: &DeploymentObservation,
    blockers: &mut Vec<Blocker>,
) {
    if observation.activation_level != request.profile.activation_level
        || observation.activation_level.0 == 0
    {
        blockers.push(incomplete(format!(
            "published activation level {}",
            observation.activation_level.0
        )));
    }
    if observation.replica_auth != request.profile.replica_auth {
        blockers.push(incomplete("replica authentication".to_owned()));
    }
    if let Some(target) = observation.pending_activation {
        blockers.push(Blocker {
            kind: BlockerKind::PendingOperation,
            owner: BlockerOwner::Operator,
            subject: format!("activation to level {}", target.0),
            next_action: NextAction::FinishOperation,
        });
    }
}

/// A route that is no worse in interruption and in rollback than every other, then the shortest.
/// When the least disruptive routes recover worse, the operator chooses.
fn preferred_route(routes: &RouteSearch) -> Preference {
    let cost = |route: &Route| (route.worst_interruption(), route.weakest_rollback());
    let Some(minimum) = routes
        .feasible
        .iter()
        .map(cost)
        .reduce(|left, right| (left.0.min(right.0), left.1.min(right.1)))
    else {
        return Preference::None;
    };
    routes
        .feasible
        .iter()
        .filter(|route| cost(route) == minimum)
        .min_by_key(|route| route.steps.len())
        .map_or(Preference::Tradeoff, |route| {
            Preference::Route(route.clone())
        })
}

const fn incomplete(subject: String) -> Blocker {
    Blocker {
        kind: BlockerKind::IncompleteObservation,
        owner: BlockerOwner::Operator,
        subject,
        next_action: NextAction::ObserveAgain,
    }
}

fn evidence_blockers(
    observation: &DeploymentObservation,
    modes: &BTreeSet<StepMode>,
    blockers: &mut Vec<Blocker>,
) {
    let known: BTreeSet<_> = observation.slots.iter().map(|slot| slot.slot).collect();
    let voters: BTreeSet<_> = observation
        .slots
        .iter()
        .filter(|slot| slot.role == SlotRole::Voter)
        .map(|slot| slot.slot)
        .collect();
    let reported: BTreeSet<_> = observation
        .groups
        .iter()
        .map(|group| group.namespace)
        .collect();
    let ready: BTreeSet<_> = observation
        .slots
        .iter()
        .filter(|slot| slot.health == SlotHealth::Ready)
        .map(|slot| slot.slot)
        .collect();
    let metadata = GroupNamespace(METADATA_GROUP);
    if !observation.committed_groups.contains_key(&metadata) {
        blockers.push(incomplete(metadata.to_string()));
    }
    for namespace in observation.committed_groups.keys() {
        if !reported.contains(namespace) {
            blockers.push(incomplete(namespace.to_string()));
        }
    }
    let mut disks = BTreeSet::new();
    for slot in &observation.slots {
        if slot.slot.0 >= CLUSTER_NODE_SLOTS {
            blockers.push(incomplete(slot.slot.to_string()));
        }
        if slot.disk.0 == 0 || !disks.insert(slot.disk) {
            blockers.push(incomplete(format!("disk for {}", slot.slot)));
        }
    }
    let stopped = modes.contains(&StepMode::CoordinatedRestart);
    if stopped {
        let covered: BTreeSet<_> = observation
            .volumes
            .iter()
            .flat_map(|volume| volume.slots.iter().copied())
            .collect();
        for slot in known.symmetric_difference(&covered) {
            blockers.push(incomplete(format!("volume for {slot}")));
        }
    }
    for group in &observation.groups {
        if (group.namespace == metadata) != (group.revision.created_revision == 0)
            || observation.committed_groups.get(&group.namespace) != Some(&group.revision)
        {
            blockers.push(incomplete(group.namespace.to_string()));
        }
        if group.voters.is_empty() || (group.namespace == metadata && group.voters != voters) {
            blockers.push(incomplete(format!("voters of {}", group.namespace)));
        }
        for slot in group
            .voters
            .difference(&voters)
            .chain(group.eligible.difference(&group.voters))
            .chain(
                group
                    .unobserved
                    .iter()
                    .filter(|slot| ready.contains(slot) || !group.voters.contains(slot)),
            )
        {
            blockers.push(incomplete(format!("{} on {slot}", group.namespace)));
        }
        if group
            .voters
            .difference(&group.eligible)
            .any(|slot| ready.contains(slot) && !group.unobserved.contains(slot))
        {
            blockers.push(Blocker {
                kind: BlockerKind::GroupDegraded,
                owner: BlockerOwner::Operator,
                subject: group.namespace.to_string(),
                next_action: NextAction::RestoreHealth,
            });
        }
        if !modes.contains(&StepMode::Rolling)
            && let Some(operation) = &group.busy
        {
            blockers.push(Blocker {
                kind: BlockerKind::PendingOperation,
                owner: BlockerOwner::Cluster,
                subject: format!("{} ({operation})", group.namespace),
                next_action: NextAction::FinishOperation,
            });
        }
    }
}

fn deployment_blockers(
    route: &Route,
    observation: &DeploymentObservation,
    control: &ControlProof,
    blockers: &mut Vec<Blocker>,
) {
    let modes: BTreeSet<StepMode> = route.steps.iter().map(|step| step.mode).collect();
    artifact_drift(observation, blockers);
    evidence_blockers(observation, &modes, blockers);
    for slot in &observation.slots {
        match slot.health {
            SlotHealth::Ready => {}
            SlotHealth::Recovering => blockers.push(Blocker {
                kind: BlockerKind::UnhealthySlot,
                owner: BlockerOwner::Cluster,
                subject: slot.slot.to_string(),
                next_action: NextAction::AwaitRecovery,
            }),
            SlotHealth::Unknown => blockers.push(Blocker {
                kind: BlockerKind::IncompleteObservation,
                owner: BlockerOwner::Operator,
                subject: slot.slot.to_string(),
                next_action: NextAction::ObserveAgain,
            }),
            SlotHealth::Unreachable => blockers.push(Blocker {
                kind: BlockerKind::UnhealthySlot,
                owner: BlockerOwner::Operator,
                subject: slot.slot.to_string(),
                next_action: NextAction::RestoreHealth,
            }),
        }
    }
    for operation in &observation.pending_operations {
        blockers.push(Blocker {
            kind: BlockerKind::PendingOperation,
            owner: BlockerOwner::Operator,
            subject: operation.clone(),
            next_action: NextAction::FinishOperation,
        });
    }
    if modes.contains(&StepMode::Rolling) {
        rolling_blockers(observation, blockers);
    }
    let stops_everything = modes.contains(&StepMode::CoordinatedRestart);
    if stops_everything
        && !observation.slots.iter().any(|slot| slot.disk.0 == 0)
        && !observation.recovery_point.as_ref().is_some_and(|point| {
            let all_slots = point.disks.len() == observation.slots.len();
            point.lifetime == observation.lifetime
                && all_slots
                && observation
                    .slots
                    .iter()
                    .all(|slot| point.disks.get(&slot.slot) == Some(&slot.disk))
        })
    {
        blockers.push(Blocker {
            kind: BlockerKind::NoRecoveryPoint,
            owner: BlockerOwner::Operator,
            subject: "deployment".to_owned(),
            next_action: NextAction::TakeBackup,
        });
    }
    if control.supervision != Supervision::ExclusiveLocal || !control.restart_policies_disabled {
        blockers.push(Blocker {
            kind: BlockerKind::NoExclusiveControl,
            owner: BlockerOwner::Operator,
            subject: "supervisor".to_owned(),
            next_action: NextAction::AcquireControl,
        });
    }
    for volume in &observation.volumes {
        if volume
            .required
            .checked_add(volume.reserve)
            .is_none_or(|peak| peak > volume.available)
        {
            blockers.push(Blocker {
                kind: BlockerKind::InsufficientCapacity,
                owner: BlockerOwner::Operator,
                subject: volume.volume.clone(),
                next_action: NextAction::FreeSpace,
            });
        }
    }
}

/// Slots on one build line must run one executable. Each slot's own configuration is pinned in the assessment digest.
fn artifact_drift(observation: &DeploymentObservation, blockers: &mut Vec<Blocker>) {
    if let Some(first) = observation.slots.first()
        && let Some(release) = &first.release
        && observation
            .slots
            .iter()
            .any(|slot| slot.executable != first.executable)
    {
        blockers.push(Blocker {
            kind: BlockerKind::ArtifactDrift,
            owner: BlockerOwner::Operator,
            subject: release.to_string(),
            next_action: NextAction::UnifySource,
        });
    }
}

/// A rolling stop needs every other voter of every group it touches eligible,
/// at least three voters, and a second rack where the group spans racks.
fn rolling_blockers(observation: &DeploymentObservation, blockers: &mut Vec<Blocker>) {
    let racks: BTreeMap<NodeSlot, Option<u32>> = observation
        .slots
        .iter()
        .map(|slot| (slot.slot, slot.rack))
        .collect();
    for group in &observation.groups {
        if group.voters.len() < 3 {
            blockers.push(Blocker {
                kind: BlockerKind::GroupTooSmall,
                owner: BlockerOwner::Operator,
                subject: group.namespace.to_string(),
                next_action: NextAction::ReplaceGroup,
            });
            continue;
        }
        if let Some(operation) = &group.busy {
            blockers.push(Blocker {
                kind: BlockerKind::PendingOperation,
                owner: BlockerOwner::Cluster,
                subject: format!("{} ({operation})", group.namespace),
                next_action: NextAction::FinishOperation,
            });
            continue;
        }
        if !group.eligible.is_superset(&group.voters) {
            continue;
        }
        let spans = |members: &BTreeSet<NodeSlot>| {
            members
                .iter()
                .filter_map(|slot| racks.get(slot).copied().flatten())
                .collect::<BTreeSet<u32>>()
                .len()
                > 1
        };
        if spans(&group.voters)
            && group.voters.iter().any(|stopped| {
                let remaining: BTreeSet<NodeSlot> = group
                    .voters
                    .iter()
                    .copied()
                    .filter(|slot| slot != stopped)
                    .collect();
                !spans(&remaining)
            })
        {
            blockers.push(Blocker {
                kind: BlockerKind::RackLoss,
                owner: BlockerOwner::Operator,
                subject: group.namespace.to_string(),
                next_action: NextAction::ReplaceGroup,
            });
        }
    }
}

/// The outcome of choosing among feasible routes.
enum Preference {
    /// No feasible route.
    None,
    /// Feasible routes trade interruption against rollback.
    Tradeoff,
    /// The route to run.
    Route(Route),
}

#[derive(Serialize)]
struct DigestInputs<'inputs> {
    request: &'inputs AssessmentRequest,
    matrix: &'inputs SupportMatrix,
    lifetime: ClusterLifetime,
    activation_level: ActivationLevel,
    pending_activation: Option<ActivationLevel>,
    replica_auth: bool,
    slots: Vec<DigestSlot<'inputs>>,
    committed_groups: &'inputs BTreeMap<GroupNamespace, GroupRevision>,
    groups: Vec<(GroupNamespace, GroupRevision, &'inputs BTreeSet<NodeSlot>)>,
    volumes: BTreeMap<&'inputs str, (u64, &'inputs BTreeSet<NodeSlot>)>,
    recovery_point: Option<&'inputs RecoveryPoint>,
    control: &'inputs ControlProof,
}

#[derive(Serialize)]
struct DigestSlot<'inputs> {
    slot: NodeSlot,
    disk: DiskIncarnation,
    release: Option<&'inputs ReleaseKey>,
    executable: Digest,
    configuration: Digest,
    role: SlotRole,
    rack: Option<u32>,
}

/// The digest of the inputs that must not change between assessment and
/// execution. Health, eligibility and free space are launch predicates
/// instead, so a fresh sample never changes it.
fn input_digest(
    matrix: &SupportMatrix,
    request: &AssessmentRequest,
    observation: &DeploymentObservation,
    control: &ControlProof,
) -> Result<Digest, AssessmentError> {
    let mut slots: Vec<DigestSlot<'_>> = observation
        .slots
        .iter()
        .map(|slot| DigestSlot {
            slot: slot.slot,
            disk: slot.disk,
            release: slot.release.as_ref(),
            executable: slot.executable,
            configuration: slot.configuration,
            role: slot.role,
            rack: slot.rack,
        })
        .collect();
    slots.sort_by_key(|slot| slot.slot);
    let mut groups: Vec<(GroupNamespace, GroupRevision, &BTreeSet<NodeSlot>)> = observation
        .groups
        .iter()
        .map(|group| (group.namespace, group.revision, &group.voters))
        .collect();
    groups.sort_by_key(|(namespace, ..)| *namespace);
    if let Some(pair) = slots.windows(2).find(|pair| pair[0].slot == pair[1].slot) {
        return Err(AssessmentError::DuplicateSlot(pair[0].slot));
    }
    if let Some(pair) = groups.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(AssessmentError::DuplicateGroup(pair[0].0));
    }
    let mut volumes = BTreeMap::new();
    let mut filesystems = BTreeSet::new();
    for volume in &observation.volumes {
        if !filesystems.insert(volume.filesystem)
            || volumes
                .insert(volume.volume.as_str(), (volume.filesystem, &volume.slots))
                .is_some()
        {
            return Err(AssessmentError::DuplicateVolume(volume.volume.clone()));
        }
    }
    let inputs = DigestInputs {
        request,
        matrix,
        lifetime: observation.lifetime,
        activation_level: observation.activation_level,
        pending_activation: observation.pending_activation,
        replica_auth: observation.replica_auth,
        slots,
        committed_groups: &observation.committed_groups,
        groups,
        volumes,
        recovery_point: observation.recovery_point.as_ref(),
        control,
    };
    // Every field is a sorted collection or a fixed struct, so the encoding is canonical.
    let mut hasher = blake3::Hasher::new();
    let mut writer = BufWriter::new(&mut hasher);
    serde_json::to_writer(&mut writer, &inputs)?;
    writer.flush().map_err(serde_json::Error::io)?;
    drop(writer);
    Ok(Digest(*hasher.finalize().as_bytes()))
}

#[cfg(test)]
mod tests;
