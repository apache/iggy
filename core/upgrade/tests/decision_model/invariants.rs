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

use crate::actions::{Model, attempt_complete};
use crate::spec::{DEPLOYMENTS, GROUPS, QUORUM};
use crate::state::{
    Content, Decision, Phase, Restored, Selection, Stage, Voter, VoterStatus, World, Write,
};
use std::fmt;
use strum::{Display, EnumIter};

/// A broken property. History violations come from the independent ledger
/// and the observable state, promise violations from what a guard is
/// supposed to establish.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Violation {
    ConflictingWritableOwners { group: usize },
    SourceServesAfterGrant { generation: u8, group: usize },
    AcknowledgedWriteLost { generation: u8 },
    RecoveryCopyLost { group: usize },
    ArchiveContradictsHistory,
    StaleSeal { generation: u8, group: usize },
    ReferencedObjectErased,
    ConflictingDecisions,
    OpenedWithoutPrerequisites { group: usize },
    OpenedWithoutEquivalence { group: usize },
    AcceptedWithoutSelection { generation: u8 },
    AcknowledgedByNonOwner { deployment: u8 },
    StagingReclaimedAfterGrant,
    StaleDispatchStopped { term: u8, boot: u8 },
    SignedWithoutApplying { voter: usize },
    CertificateBelowQuorum { distinct: usize },
}

/// The first step a nonterminal state still lacks on its way to finishing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Prerequisite {
    CoordinatorDown,
    SealingNotStarted,
    SealMissing,
    ManifestMissing,
    ImportMissing,
    ImportsOpen,
    TargetRestartPending,
    TargetNotPrepared,
    DecisionNotRequested,
    DecisionNotProposed,
    DecisionNotQuorumCommitted,
    CommitUnknown,
    DecisionNotApplied,
    SignaturesMissing,
    CancellationMissing,
    SourceNotSelected,
    TargetNotSelected,
    ResumeMissing,
    ExternalReprovisioning,
    ProofNotAccepted,
    OpeningMissing,
    GroupNotOpened,
    GrantNotRecorded,
    VerificationMissing,
    WriteMissing,
    SourceNotRetired,
    NextAttemptNotReserved,
}

impl Violation {
    #[must_use]
    pub const fn is_history(&self) -> bool {
        !matches!(
            self,
            Self::SignedWithoutApplying { .. } | Self::CertificateBelowQuorum { .. }
        )
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConflictingWritableOwners { group } => {
                write!(formatter, "two writable owners of group {group}")
            }
            Self::SourceServesAfterGrant { generation, group } => write!(
                formatter,
                "source group {group} serves after attempt {generation} committed Grant"
            ),
            Self::AcknowledgedWriteLost { generation } => write!(
                formatter,
                "the write acknowledged in attempt {generation} is missing from the owner"
            ),
            Self::RecoveryCopyLost { group } => {
                write!(formatter, "the owner holds no copy of group {group}")
            }
            Self::ArchiveContradictsHistory => write!(
                formatter,
                "the archived certificate contradicts the committed source decision"
            ),
            Self::StaleSeal { generation, group } => write!(
                formatter,
                "group {group} sealed for attempt {generation} after its cancellation"
            ),
            Self::ReferencedObjectErased => write!(
                formatter,
                "the shared object was erased while the destination references it"
            ),
            Self::ConflictingDecisions => {
                write!(formatter, "Abort and Grant both durable on a write quorum")
            }
            Self::OpenedWithoutPrerequisites { group } => write!(
                formatter,
                "group {group} opened without both seals, the committed and archived Grant and the target selection"
            ),
            Self::OpenedWithoutEquivalence { group } => write!(
                formatter,
                "group {group} opened with content that differs from the sealed cut"
            ),
            Self::AcceptedWithoutSelection { generation } => write!(
                formatter,
                "the destination accepted attempt {generation} before the record selected it"
            ),
            Self::AcknowledgedByNonOwner { deployment } => write!(
                formatter,
                "deployment {deployment} acknowledged a write without application authority"
            ),
            Self::StagingReclaimedAfterGrant => write!(
                formatter,
                "the destination staging was reclaimed after Grant committed"
            ),
            Self::StaleDispatchStopped { term, boot } => write!(
                formatter,
                "a stop for term {term} boot {boot} stopped a later boot or term"
            ),
            Self::SignedWithoutApplying { voter } => write!(
                formatter,
                "voter {voter} signed a decision it had not applied"
            ),
            Self::CertificateBelowQuorum { distinct } => write!(
                formatter,
                "the certificate names {distinct} distinct voters"
            ),
        }
    }
}

impl Model<'_> {
    #[must_use]
    pub fn violations(&self, world: &World) -> Vec<Violation> {
        let mut found: Vec<Violation> = world
            .ledger
            .breach
            .into_iter()
            .chain(world.ledger.promise)
            .collect();
        for group in 0..GROUPS {
            let writable = (0..DEPLOYMENTS)
                .filter(|deployment| world.groups[*deployment][group].phase == Phase::Serving)
                .count()
                + usize::from(world.restored == Restored::Serving);
            if writable > 1 {
                found.push(Violation::ConflictingWritableOwners { group });
            }
            if world.group(world.ledger.owner, group).content == Content::EMPTY {
                found.push(Violation::RecoveryCopyLost { group });
            }
        }
        for generation in 1..=world.generation {
            let slot = usize::from(generation - 1);
            let source = world.ledger.sources[slot];
            for group in 0..GROUPS {
                let phase = world.group(source, group).phase;
                if world.ledger.committed[slot] == Some(Decision::Grant) && phase == Phase::Serving
                {
                    found.push(Violation::SourceServesAfterGrant { generation, group });
                }
                if world.ledger.cancelled[slot][group] && phase == (Phase::Sealed { generation }) {
                    found.push(Violation::StaleSeal { generation, group });
                }
            }
            if let Some(deployment) = world.ledger.acknowledged[slot]
                && !world.group(world.ledger.owner, 0).content.contains(Write {
                    deployment,
                    generation,
                })
            {
                found.push(Violation::AcknowledgedWriteLost { generation });
            }
        }
        if world.ledger.captured & !world.group(world.ledger.owner, 0).content.captured != 0 {
            found.push(Violation::AcknowledgedWriteLost {
                generation: world.generation,
            });
        }
        if let (Some(archived), Some(committed)) = (
            world.coordinator.archive,
            world.ledger.committed[world.slot()],
        ) && archived != committed
        {
            found.push(Violation::ArchiveContradictsHistory);
        }
        if self.spec.shared_object && !world.object.present && world.object.destination_reference {
            found.push(Violation::ReferencedObjectErased);
        }
        found
    }

    /// The last attempt reached its terminal state.
    #[must_use]
    pub fn succeeded(&self, world: &World) -> bool {
        world.generation == self.spec.generations && attempt_complete(world)
    }

    /// Classifies what a nonterminal state still lacks, in protocol order.
    #[must_use]
    pub fn missing(&self, world: &World) -> Prerequisite {
        if attempt_complete(world) {
            if world.record.selection == Selection::Source
                && world.target(world.destination()).stage != Stage::Reprovisioned
            {
                return Prerequisite::ExternalReprovisioning;
            }
            return Prerequisite::NextAttemptNotReserved;
        }
        if !world.coordinator.up {
            return Prerequisite::CoordinatorDown;
        }
        match world.record.selection {
            Selection::Reserved => match world.coordinator.archive {
                None => self.missing_decision(world),
                Some(Decision::Abort) => {
                    if world.coordinator.cancelled.iter().all(|done| *done) {
                        Prerequisite::SourceNotSelected
                    } else {
                        Prerequisite::CancellationMissing
                    }
                }
                Some(Decision::Grant) => Prerequisite::TargetNotSelected,
            },
            Selection::Source => missing_after_abort(world),
            Selection::Target => missing_after_grant(world),
        }
    }

    fn missing_decision(&self, world: &World) -> Prerequisite {
        let generation = world.generation;
        let voters = &world.metadata.voters;
        let up = |voter: &&Voter| voter.status == VoterStatus::Up;
        if world.ledger.committed[world.slot()].is_some() {
            return if !voters.iter().filter(up).any(|voter| voter.commit_known) {
                Prerequisite::CommitUnknown
            } else if voters
                .iter()
                .filter(|voter| voter.applied.is_some())
                .count()
                < QUORUM
            {
                Prerequisite::DecisionNotApplied
            } else {
                Prerequisite::SignaturesMissing
            };
        }
        if voters.iter().any(|voter| voter.entry.is_some()) {
            return Prerequisite::DecisionNotQuorumCommitted;
        }
        if world.requested(generation, Decision::Abort)
            || world.requested(generation, Decision::Grant)
        {
            return Prerequisite::DecisionNotProposed;
        }
        let source = world.source();
        let destination = world.destination();
        if !world.metadata.sealing {
            return Prerequisite::SealingNotStarted;
        }
        if (0..GROUPS).any(|group| world.group(source, group).phase != Phase::Sealed { generation })
            && !world.metadata.manifest
        {
            return Prerequisite::SealMissing;
        }
        if !world.metadata.manifest {
            return Prerequisite::ManifestMissing;
        }
        match world.target(destination).stage {
            Stage::Importing => {
                if (0..GROUPS).any(|group| world.group(destination, group).progress < generation) {
                    Prerequisite::ImportMissing
                } else {
                    Prerequisite::ImportsOpen
                }
            }
            Stage::Closed => {
                if self.spec.dispatch && !world.process.restarted {
                    Prerequisite::TargetRestartPending
                } else {
                    Prerequisite::TargetNotPrepared
                }
            }
            Stage::Idle
            | Stage::Prepared
            | Stage::Accepted
            | Stage::Opened
            | Stage::Reprovisioned => Prerequisite::DecisionNotRequested,
        }
    }
}

fn missing_after_abort(world: &World) -> Prerequisite {
    let source = world.source();
    if (0..GROUPS).any(|group| world.group(source, group).phase != Phase::Serving) {
        Prerequisite::ResumeMissing
    } else {
        Prerequisite::WriteMissing
    }
}

fn missing_after_grant(world: &World) -> Prerequisite {
    let source = world.source();
    let destination = world.destination();
    match world.target(destination).stage {
        Stage::Prepared => return Prerequisite::ProofNotAccepted,
        Stage::Accepted => return Prerequisite::OpeningMissing,
        Stage::Idle | Stage::Importing | Stage::Closed | Stage::Opened | Stage::Reprovisioned => {}
    }
    if (0..GROUPS).any(|group| world.group(destination, group).phase != Phase::Serving) {
        Prerequisite::GroupNotOpened
    } else if (0..GROUPS)
        .any(|group| matches!(world.group(source, group).phase, Phase::Sealed { .. }))
    {
        Prerequisite::GrantNotRecorded
    } else if !world.coordinator.verified {
        Prerequisite::VerificationMissing
    } else {
        Prerequisite::SourceNotRetired
    }
}
