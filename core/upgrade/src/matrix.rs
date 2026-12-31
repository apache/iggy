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

use crate::release::{
    ActivationLevel, LinkRefusal, LinkVerdict, ProtocolRange, ReleaseIdentity, ReleaseKey,
};
use iggy_binary_protocol::ROUTES_BY_EPOCH;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;

/// The longest chain of steps a route search follows.
pub const MAX_ROUTE_STEPS: usize = 6;
const FIRST_EPOCH_ROUTING_REVISION: u32 = 12;

/// How one step changes the release of a deployment.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumIter,
    strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum StepMode {
    /// Replace one node at a time on its own disk while the others serve.
    Rolling,
    /// Stop every voter and learner, then restart all of them on the same disks.
    CoordinatedRestart,
    /// Copy the application state into an independent cluster and hand authority over once.
    OnlineTransfer,
}

/// What applications see during one step.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Interruption {
    /// Connections can reset and elections can delay requests.
    ConnectionResets,
    /// Writes pause for the final fence and clients reconnect to the destination.
    FinalPause,
    /// Every node stops, nothing serves until the whole set restarts.
    FullStop,
}

/// How an operator goes back after the step.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, strum::Display,
)]
#[strum(serialize_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Rollback {
    /// Reinstall the previous binary one node at a time.
    PreviousBinary,
    /// Stop every node and restore the coordinated backup, losing later writes.
    CoordinatedRestore,
    /// After the decision only forward recovery or a new transfer remains.
    ForwardOnly,
}

/// What a step needs and leaves behind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepConditions {
    /// Whether the step needs replica authentication enabled.
    pub requires_replica_auth: bool,
    /// The highest activated release level the source may run at.
    pub max_source_level: ActivationLevel,
    /// The interruption the step causes.
    pub interruption: Interruption,
    /// The way back after the step.
    pub rollback: Rollback,
}

/// The evidence behind a step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Qualification {
    /// The named tests executed this exact step and passed.
    Qualified {
        /// The test selectors that exercised the step.
        evidence: Vec<String>,
    },
    /// No test has executed the step yet.
    Unqualified,
}

/// One directed step between two build lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MigrationStep {
    /// The build line the deployment runs before the step.
    pub from: ReleaseKey,
    /// The build line it runs after.
    pub to: ReleaseKey,
    /// How the step moves the deployment.
    pub mode: StepMode,
    /// What the step needs.
    pub conditions: StepConditions,
    /// The evidence behind the step.
    pub qualification: Qualification,
}

/// How an installed client registers and selects a protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ClientProtocol {
    /// A client that always sends this packed protocol version.
    Fixed(u32),
    /// A client that registers first and binds at the highest shared protocol.
    Negotiated {
        /// Packed version sent on the initial login.
        registration: u32,
        /// Oldest packed protocol the client can use.
        minimum: u32,
        /// Newest packed protocol the client can use.
        maximum: u32,
    },
}

impl ClientProtocol {
    fn refused_by(self, target: &ReleaseIdentity) -> Option<u32> {
        let refused_login = |version| {
            let login = if target.key.wire.0 >= FIRST_EPOCH_ROUTING_REVISION {
                version & !ROUTES_BY_EPOCH
            } else {
                version
            };
            (!target.protocol.accepts(login)).then_some(login)
        };
        match self {
            Self::Fixed(version) => refused_login(version),
            Self::Negotiated {
                registration,
                minimum,
                maximum,
            } => {
                let supported = ProtocolRange { minimum, maximum };
                if let Some(login) = refused_login(registration) {
                    return Some(login);
                }
                supported
                    .intersection(target.protocol)
                    .is_none()
                    .then_some(maximum)
            }
        }
    }
}

/// The facts about a deployment that decide which routes it can take.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentProfile {
    /// Whether replica authentication is enabled on every node.
    pub replica_auth: bool,
    /// The activated release level of the deployment.
    pub activation_level: ActivationLevel,
    /// The registration and supported protocols of each installed client.
    pub installed_client_protocols: BTreeSet<ClientProtocol>,
    /// The modes the operator accepts for this upgrade.
    pub accepted_modes: BTreeSet<StepMode>,
}

/// One route the search found, feasible as a whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    /// The steps in order.
    pub steps: Vec<MigrationStep>,
}

impl Route {
    /// The most disruptive interruption of any step.
    #[must_use]
    pub fn worst_interruption(&self) -> Option<Interruption> {
        self.steps
            .iter()
            .map(|step| step.conditions.interruption)
            .max()
    }

    /// The weakest way back over all steps, `None` for an empty route.
    #[must_use]
    pub fn weakest_rollback(&self) -> Option<Rollback> {
        self.steps.iter().map(|step| step.conditions.rollback).max()
    }
}

impl fmt::Display for Route {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, step) in self.steps.iter().enumerate() {
            if index > 0 {
                write!(formatter, ", then ")?;
            }
            write!(
                formatter,
                "{} to {} by {} ({}, rollback {})",
                step.from,
                step.to,
                step.mode,
                step.conditions.interruption,
                step.conditions.rollback
            )?;
        }
        Ok(())
    }
}

/// A route the search rejected, with the first reason that rejects it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefusedRoute {
    /// The steps as far as the search followed them.
    pub steps: Vec<(ReleaseKey, ReleaseKey, StepMode)>,
    /// The first actionable reason.
    pub reason: RouteRefusal,
}

/// Why a route cannot run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteRefusal {
    /// No step of any mode leads from the source to the target.
    NoRoute,
    /// Further steps exceed the route search limit.
    LimitReached,
    /// The matrix holds the step but no test executed it.
    UnqualifiedStep,
    /// The operator does not accept this mode.
    ModeNotAccepted,
    /// The two builds refuse each other's replica links, so no mixed service.
    MixedServiceRefused {
        /// The handshake's reason.
        refusal: LinkRefusal,
    },
    /// The executable identity of a build line is unknown.
    UnknownIdentity(ReleaseKey),
    /// The target cannot read a snapshot format the source writes.
    TargetCannotRead {
        /// The snapshot format the source writes at the deployment's level.
        format: u32,
    },
    /// The storage markers differ, and no conversion qualifies the pair.
    StorageMarkerChanged,
    /// A reverse restart needs independent replay evidence.
    WireDowngrade,
    /// The client table, state manifest or partition checkpoint is incompatible.
    PersistedFormatChanged,
    /// The step needs replica authentication, which the deployment has off.
    ReplicaAuthRequired,
    /// The deployment runs an activated level the step cannot take.
    ActivationLevelTooHigh {
        /// The deployment's level.
        level: ActivationLevel,
        /// The highest level the step accepts.
        max: ActivationLevel,
    },
    /// An installed client speaks a protocol the target refuses.
    ClientProtocolRefused {
        /// The refused protocol, packed.
        protocol: u32,
    },
    /// The source cannot export and fence, or the target cannot import.
    TransferUnsupported,
}

/// Every route from one build line to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteSearch {
    /// Routes whose individual steps passed the checks for this deployment.
    pub feasible: Vec<Route>,
    /// Routes the search rejected, each with its first reason.
    pub refused: Vec<RefusedRoute>,
}

/// The directed steps between build lines, separate from the compiled peer table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MatrixFields")]
pub struct SupportMatrix {
    steps: Vec<MigrationStep>,
    identities: Vec<ReleaseIdentity>,
}

#[derive(Deserialize)]
struct MatrixFields {
    steps: Vec<MigrationStep>,
    identities: Vec<ReleaseIdentity>,
}

impl TryFrom<MatrixFields> for SupportMatrix {
    type Error = MatrixError;

    fn try_from(fields: MatrixFields) -> Result<Self, Self::Error> {
        Self::new(fields.steps, fields.identities)
    }
}

/// A malformed release or two incompatible descriptions of one matrix entry.
#[derive(Debug, thiserror::Error)]
pub enum MatrixError {
    /// A release in the catalog is malformed.
    #[error(transparent)]
    Release(#[from] semver::Error),
    /// The build line has conflicting executable properties.
    #[error("conflicting identities for {0}")]
    Identity(ReleaseKey),
    /// A step marked qualified has no test selector.
    #[error("a qualified step must name its test evidence")]
    MissingEvidence,
    /// Two definitions disagree about the same directed step.
    #[error("conflicting {mode} steps from {from} to {to}")]
    Step {
        /// The starting release.
        from: ReleaseKey,
        /// The destination release.
        to: ReleaseKey,
        /// The upgrade mode.
        mode: StepMode,
    },
}

impl SupportMatrix {
    /// Construct a canonical matrix, coalescing identical definitions.
    ///
    /// # Errors
    /// Rejects missing qualification evidence or differing identities or steps with the same key.
    pub fn new(
        mut steps: Vec<MigrationStep>,
        identities: impl IntoIterator<Item = ReleaseIdentity>,
    ) -> Result<Self, MatrixError> {
        for step in &steps {
            if let Qualification::Qualified { evidence } = &step.qualification
                && (evidence.is_empty()
                    || evidence.iter().any(|selector| selector.trim().is_empty()))
            {
                return Err(MatrixError::MissingEvidence);
            }
        }
        steps.sort_by(|left, right| {
            (&left.from, &left.to, left.mode).cmp(&(&right.from, &right.to, right.mode))
        });
        steps.dedup();
        for pair in steps.windows(2) {
            let first = &pair[0];
            let second = &pair[1];
            if first.from == second.from && first.to == second.to && first.mode == second.mode {
                return Err(MatrixError::Step {
                    from: first.from.clone(),
                    to: first.to.clone(),
                    mode: first.mode,
                });
            }
        }
        let mut identities: Vec<ReleaseIdentity> = identities.into_iter().collect();
        identities.sort_by(|left, right| left.key.cmp(&right.key));
        identities.dedup();
        if let Some(pair) = identities
            .windows(2)
            .find(|pair| pair[0].key == pair[1].key)
        {
            return Err(MatrixError::Identity(pair[0].key.clone()));
        }
        Ok(Self { steps, identities })
    }

    /// The steps of the matrix in canonical order.
    #[must_use]
    pub fn steps(&self) -> &[MigrationStep] {
        &self.steps
    }

    /// The identity recorded for `key`.
    #[must_use]
    pub fn identity(&self, key: &ReleaseKey) -> Option<&ReleaseIdentity> {
        self.identities
            .binary_search_by(|identity| identity.key.cmp(key))
            .ok()
            .and_then(|index| self.identities.get(index))
    }

    /// Every route from `source` to `target` for `deployment`, each feasible
    /// one in full and each rejected one with its first reason.
    #[must_use]
    pub fn routes(
        &self,
        source: &ReleaseKey,
        target: &ReleaseKey,
        deployment: &DeploymentProfile,
    ) -> RouteSearch {
        let mut search = RouteSearch {
            feasible: Vec::new(),
            refused: Vec::new(),
        };
        if self.identity(source).is_none() {
            search.refused.push(RefusedRoute {
                steps: Vec::new(),
                reason: RouteRefusal::UnknownIdentity(source.clone()),
            });
            return search;
        }
        let mut path = Vec::new();
        let mut visited = BTreeSet::from([source.clone()]);
        let refusals: Vec<_> = self
            .steps
            .iter()
            .map(|step| self.refusal(step, deployment))
            .collect();
        self.walk(
            source,
            target,
            &refusals,
            &mut path,
            &mut visited,
            &mut search,
        );
        if search.feasible.is_empty() && search.refused.is_empty() {
            search.refused.push(RefusedRoute {
                steps: Vec::new(),
                reason: RouteRefusal::NoRoute,
            });
        }
        search
    }

    fn walk<'matrix>(
        &'matrix self,
        current: &ReleaseKey,
        target: &ReleaseKey,
        refusals: &[Option<RouteRefusal>],
        path: &mut Vec<&'matrix MigrationStep>,
        visited: &mut BTreeSet<ReleaseKey>,
        search: &mut RouteSearch,
    ) {
        let start = self.steps.partition_point(|step| &step.from < current);
        let end = self.steps.partition_point(|step| &step.from <= current);
        let mut outgoing = self.steps[start..end].iter().zip(&refusals[start..end]);
        if path.len() >= MAX_ROUTE_STEPS {
            if outgoing.any(|(step, refusal)| refusal.is_none() && !visited.contains(&step.to))
                && !search
                    .refused
                    .iter()
                    .any(|entry| entry.reason == RouteRefusal::LimitReached)
            {
                search.refused.push(RefusedRoute {
                    steps: Vec::new(),
                    reason: RouteRefusal::LimitReached,
                });
            }
            return;
        }
        let same_build = current == target;
        for (step, refusal) in outgoing {
            // A same-build step is a route of its own, never a hop inside a chain.
            if (step.from == step.to) != (same_build && path.is_empty()) {
                continue;
            }
            if step.from != step.to && visited.contains(&step.to) {
                continue;
            }
            path.push(step);
            if let Some(reason) = refusal.clone() {
                search.refused.push(RefusedRoute {
                    steps: path
                        .iter()
                        .map(|hop| (hop.from.clone(), hop.to.clone(), hop.mode))
                        .collect(),
                    reason,
                });
            } else if &step.to == target {
                search.feasible.push(Route {
                    steps: path.iter().map(|hop| (*hop).clone()).collect(),
                });
            } else if step.from != step.to {
                let _: bool = visited.insert(step.to.clone());
                self.walk(&step.to, target, refusals, path, visited, search);
                let _: bool = visited.remove(&step.to);
            }
            let _: Option<&MigrationStep> = path.pop();
        }
    }

    /// The first reason `step` cannot run for `deployment`, checked in the
    /// order an operator can act on them.
    fn refusal(
        &self,
        step: &MigrationStep,
        deployment: &DeploymentProfile,
    ) -> Option<RouteRefusal> {
        if !deployment.accepted_modes.contains(&step.mode) {
            return Some(RouteRefusal::ModeNotAccepted);
        }
        let Some(from) = self.identity(&step.from) else {
            return Some(RouteRefusal::UnknownIdentity(step.from.clone()));
        };
        let Some(to) = self.identity(&step.to) else {
            return Some(RouteRefusal::UnknownIdentity(step.to.clone()));
        };
        if let Some(reason) = mode_refusal(step.mode, from, to, deployment.activation_level) {
            return Some(reason);
        }
        if step.conditions.requires_replica_auth && !deployment.replica_auth {
            return Some(RouteRefusal::ReplicaAuthRequired);
        }
        let max = step.conditions.max_source_level.min(to.activation_level);
        if deployment.activation_level > max {
            return Some(RouteRefusal::ActivationLevelTooHigh {
                level: deployment.activation_level,
                max,
            });
        }
        if let Some(protocol) = deployment
            .installed_client_protocols
            .iter()
            .find_map(|client| client.refused_by(to))
        {
            return Some(RouteRefusal::ClientProtocolRefused { protocol });
        }
        matches!(step.qualification, Qualification::Unqualified)
            .then_some(RouteRefusal::UnqualifiedStep)
    }
}

/// Why `mode` cannot move a deployment from `from` to `to`, judged on the
/// identities the executables report.
fn mode_refusal(
    mode: StepMode,
    from: &ReleaseIdentity,
    to: &ReleaseIdentity,
    level: ActivationLevel,
) -> Option<RouteRefusal> {
    let source_format = if level.0 > 1 {
        from.snapshots.newest()
    } else {
        from.snapshots.written
    };
    match mode {
        StepMode::Rolling => match from.link(to) {
            LinkVerdict::SameIdentity | LinkVerdict::Listed => None,
            LinkVerdict::Incompatible(refusal) => {
                Some(RouteRefusal::MixedServiceRefused { refusal })
            }
        },
        StepMode::CoordinatedRestart if to.key.wire < from.key.wire => {
            Some(RouteRefusal::WireDowngrade)
        }
        StepMode::CoordinatedRestart if from.storage_marker != to.storage_marker => {
            Some(RouteRefusal::StorageMarkerChanged)
        }
        StepMode::CoordinatedRestart
            if from.client_table_magic != to.client_table_magic
                || from.state_manifest_magic != to.state_manifest_magic
                || !to.checkpoints.reads(from.checkpoints.written)
                || (level.0 > 1 && !to.checkpoints.reads(from.checkpoints.activated))
                || (from.checkpoints.linked != 0
                    && !to.checkpoints.reads(from.checkpoints.linked)) =>
        {
            Some(RouteRefusal::PersistedFormatChanged)
        }
        StepMode::CoordinatedRestart if !to.snapshots.reads(from.snapshots.written) => {
            Some(RouteRefusal::TargetCannotRead {
                format: from.snapshots.written,
            })
        }
        StepMode::CoordinatedRestart if !to.snapshots.reads(source_format) => {
            Some(RouteRefusal::TargetCannotRead {
                format: source_format,
            })
        }
        StepMode::CoordinatedRestart => None,
        StepMode::OnlineTransfer => {
            (!from.exporter || !to.importer).then_some(RouteRefusal::TransferUnsupported)
        }
    }
}

impl fmt::Display for RouteRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitReached => write!(formatter, "search stopped after {MAX_ROUTE_STEPS} steps"),
            Self::NoRoute => write!(formatter, "no step leads to the target"),
            Self::UnqualifiedStep => write!(formatter, "no test has executed this step"),
            Self::ModeNotAccepted => write!(formatter, "the operator does not accept this mode"),
            Self::MixedServiceRefused { refusal } => {
                write!(
                    formatter,
                    "the builds refuse each other's replica links ({refusal})"
                )
            }
            Self::UnknownIdentity(key) => write!(formatter, "the identity of {key} is unknown"),
            Self::TargetCannotRead { format } => {
                write!(
                    formatter,
                    "the target cannot read metadata snapshot format {format}"
                )
            }
            Self::StorageMarkerChanged => formatter.write_str("the storage marker differs"),
            Self::WireDowngrade => {
                formatter.write_str("a reverse restart to an older wire revision is unqualified")
            }
            Self::PersistedFormatChanged => formatter.write_str(
                "the client table, state manifest or partition checkpoint is incompatible",
            ),
            Self::ReplicaAuthRequired => write!(formatter, "the step needs replica authentication"),
            Self::ActivationLevelTooHigh { level, max } => write!(
                formatter,
                "the deployment runs release level {}, the step accepts at most {}",
                level.0, max.0
            ),
            Self::ClientProtocolRefused { protocol } => write!(
                formatter,
                "an installed client speaks protocol {}, which the target refuses",
                iggy_binary_protocol::version::ProtocolVersion(*protocol)
            ),
            Self::TransferUnsupported => write!(
                formatter,
                "the source cannot export and fence or the target cannot import"
            ),
        }
    }
}
