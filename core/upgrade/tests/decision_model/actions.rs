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

use crate::invariants::Violation;
use crate::spec::{
    FIRST_DESTINATION, GROUPS, Guard, ORIGINAL, QUORUM, SECOND_DESTINATION, Spec, VOTERS,
};
use crate::state::{
    Content, Decision, Disposition, Metadata, Phase, Record, Restored, STOP_SLOTS, Selection,
    Stage, Target, VOTER_BOOTS, Voter, VoterStatus, World, Write, decision_bit, generation_bits,
    group_bit, prepare_bit, signature_bit, stop_bit,
};
use std::fmt;
use strum::IntoEnumIterator;

/// One step of the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Action {
    ExpirePause,
    StartSealing,
    Seal {
        generation: u8,
        group: usize,
    },
    CommitManifest,
    AdmitImport {
        generation: u8,
        group: usize,
    },
    CompleteImport {
        deployment: u8,
        group: usize,
    },
    CloseImports,
    DispatchRestart,
    DeliverStop {
        term: u8,
        boot: u8,
    },
    CrashTarget,
    StartTarget,
    Prepare,
    RequestDecision {
        decision: Decision,
    },
    DeliverCompetingDecision {
        decision: Decision,
    },
    Propose {
        voter: usize,
        decision: Decision,
    },
    Replicate {
        voter: usize,
        view: u8,
        decision: Decision,
    },
    SyncVoter {
        voter: usize,
    },
    Commit {
        voter: usize,
    },
    LearnCommit {
        voter: usize,
    },
    Apply {
        voter: usize,
    },
    Elect {
        primary: usize,
        partner: usize,
    },
    Repair {
        voter: usize,
    },
    CrashVoter {
        voter: usize,
    },
    RestartVoter {
        voter: usize,
    },
    LoseVoter {
        voter: usize,
    },
    LateAbort,
    CollectSignature {
        voter: usize,
        decision: Decision,
    },
    Archive {
        decision: Decision,
    },
    ConcludeOnTimeout,
    Cancel {
        group: usize,
    },
    SelectSource,
    Resume {
        group: usize,
    },
    ReprovisionExternally,
    SelectTarget,
    SendProof,
    Accept {
        generation: u8,
    },
    Open,
    OpenGroup {
        group: usize,
    },
    RecordGrant {
        group: usize,
    },
    Write {
        deployment: u8,
    },
    VerifyTarget,
    RetireSource {
        group: usize,
    },
    RestartGroup {
        deployment: u8,
        group: usize,
    },
    StartRestoredImage {
        disk: u8,
    },
    CrashCoordinator,
    TakeOver,
    Reserve,
}

/// Successors of one state, whether each step is a fault, and whether a
/// limit pruned any action.
pub struct Expansion {
    pub successors: Vec<(Action, World, bool)>,
    pub bounded: bool,
}

pub struct Model<'a> {
    pub spec: &'a Spec,
}

impl fmt::Display for Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl Model<'_> {
    #[must_use]
    pub fn expand(&self, world: &World) -> Expansion {
        let mut expansion = Expansion {
            successors: Vec::with_capacity(12),
            bounded: false,
        };
        for action in candidates(world) {
            if let Some(next) = self.apply(world, action, &mut expansion.bounded)
                && next != *world
            {
                let fault = is_fault(world, action);
                expansion.successors.push((action, next, fault));
            }
        }
        expansion
    }

    /// The world after `action`, or `None` when it is not enabled.
    #[must_use]
    pub fn apply(&self, world: &World, action: Action, bounded: &mut bool) -> Option<World> {
        let mut next = *world;
        match action {
            Action::StartSealing => start_sealing(&mut next)?,
            Action::Seal { generation, group } => self.seal(&mut next, generation, group)?,
            Action::CommitManifest => self.commit_manifest(&mut next)?,
            Action::AdmitImport { generation, group } => {
                self.admit_import(&mut next, generation, group)?;
            }
            Action::CompleteImport { deployment, group } => {
                self.complete_import(&mut next, deployment, group)?;
            }
            Action::CloseImports => self.close_imports(&mut next)?,
            Action::DispatchRestart => self.dispatch_restart(&mut next)?,
            Action::DeliverStop { term, boot } => self.deliver_stop(&mut next, term, boot)?,
            Action::CrashTarget => self.crash_target(&mut next)?,
            Action::StartTarget => self.start_target(&mut next, bounded)?,
            Action::Prepare => self.prepare(&mut next)?,
            Action::ExpirePause => {
                require(
                    next.metadata.manifest
                        && !next.decided()
                        && !next.requested(next.generation, Decision::Abort),
                )?;
                next.network.requests |= decision_bit(next.generation, Decision::Abort);
            }
            Action::RequestDecision { decision } => {
                require(next.coordinator.intent.is_none())?;
                request_decision(&mut next, decision)?;
                next.coordinator.intent = Some(decision);
            }
            Action::DeliverCompetingDecision { decision } => {
                require(other_requested(&next, decision))?;
                request_decision(&mut next, decision)?;
            }
            Action::Propose { voter, decision } => propose(&mut next, voter, decision)?,
            Action::Replicate {
                voter,
                view,
                decision,
            } => replicate(
                &mut next,
                voter,
                view,
                decision,
                self.spec.scenario == crate::spec::Scenario::VolatileReplication,
            )?,
            Action::SyncVoter { voter } => {
                let state = &mut next.metadata.voters[voter];
                require(state.status == VoterStatus::Up)?;
                state.entry = Some(state.pending.take()?);
            }
            Action::Commit { voter } => self.commit(&mut next, voter)?,
            Action::LearnCommit { voter } => learn_commit(&mut next, voter)?,
            Action::Apply { voter } => apply_decision(&mut next, voter)?,
            Action::Elect { primary, partner } => {
                self.elect(&mut next, primary, partner, bounded)?;
            }
            Action::Repair { voter } => self.repair(&mut next, voter)?,
            Action::CrashVoter { voter } => crash_voter(&mut next, voter)?,
            Action::RestartVoter { voter } => restart_voter(&mut next, voter, bounded)?,
            Action::LoseVoter { voter } => lose_voter(&mut next, voter)?,
            Action::LateAbort => self.late_abort(&mut next)?,
            Action::CollectSignature { voter, decision } => {
                self.collect_signature(&mut next, voter, decision)?;
            }
            Action::Archive { decision } => self.archive(&mut next, decision)?,
            Action::ConcludeOnTimeout => self.conclude_on_timeout(&mut next)?,
            Action::Cancel { group } => self.cancel(&mut next, group)?,
            Action::SelectSource => self.select_source(&mut next)?,
            Action::Resume { group } => resume(&mut next, group)?,
            Action::ReprovisionExternally => self.reprovision_externally(&mut next)?,
            Action::SelectTarget => select_target(&mut next)?,
            Action::SendProof => send_proof(&mut next)?,
            Action::Accept { generation } => self.accept(&mut next, generation)?,
            Action::Open => self.open(&mut next)?,
            Action::OpenGroup { group } => self.open_group(&mut next, group)?,
            Action::RecordGrant { group } => record_grant(&mut next, group)?,
            Action::Write { deployment } => {
                require(self.process_up(&next, deployment))?;
                write(
                    &mut next,
                    deployment,
                    self.spec.scenario == crate::spec::Scenario::CaptureWrite,
                    bounded,
                )?;
            }
            Action::VerifyTarget => self.verify_target(&mut next)?,
            Action::RetireSource { group } => self.retire_source(&mut next, group)?,
            Action::RestartGroup { deployment, group } => {
                self.restart_group(&mut next, deployment, group)?;
            }
            Action::StartRestoredImage { disk } => self.start_restored_image(&mut next, disk)?,
            Action::CrashCoordinator => crash_coordinator(&mut next)?,
            Action::TakeOver => {
                take_over(&mut next, bounded, self.guarded(Guard::ResumePendingGrant))?;
            }
            Action::Reserve => self.reserve(&mut next)?,
        }
        settle(&mut next);
        Some(next)
    }

    fn guarded(&self, guard: Guard) -> bool {
        self.spec.guarded(guard)
    }

    /// The process gates only the current destination, and only when dispatches are modelled.
    const fn process_up(&self, world: &World, deployment: u8) -> bool {
        !self.spec.dispatch || deployment != world.destination() || world.process.up
    }

    fn seal(&self, next: &mut World, generation: u8, group: usize) -> Option<()> {
        require(next.network.seals & group_bit(generation, group) != 0)?;
        let source = next.ledger.sources[usize::from(generation - 1)];
        let state = next.group_mut(source, group);
        let fresh = generation > state.floor || !self.guarded(Guard::GenerationFloor);
        require(state.phase == Phase::Serving && fresh)?;
        state.phase = Phase::Sealed { generation };
        state.disposition = Disposition::Sealed { generation };
        let cut = state.content;
        let slot = usize::from(generation - 1);
        if self.guarded(Guard::RefreshCapturedCut) {
            next.ledger.cuts[slot][group] = cut;
            let target = next.group_mut(next.ledger.destinations[slot], group);
            if target.progress == generation && target.content != cut {
                target.progress = 0;
            }
        }
        next.ledger.sealed[usize::from(generation - 1)][group] = true;
        Some(())
    }

    fn commit_manifest(&self, next: &mut World) -> Option<()> {
        let generation = next.generation;
        require(
            next.metadata.sealing
                && !next.metadata.manifest
                && next.ledger.committed[next.slot()].is_none(),
        )?;
        let source = next.source();
        let sealed = (0..GROUPS)
            .filter(|group| next.group(source, *group).phase == Phase::Sealed { generation })
            .count();
        let needed = if self.guarded(Guard::ManifestAfterEverySeal) {
            GROUPS
        } else {
            1
        };
        require(sealed >= needed)?;
        next.metadata.manifest = true;
        Some(())
    }

    /// Imports apply only while the import phase is open. Without the guard,
    /// a serving group still takes them.
    fn import_open(&self, world: &World, deployment: u8, group: usize) -> bool {
        let phase = world.group(deployment, group).phase;
        if self.guarded(Guard::ImportClosure) {
            world.target(deployment).stage == Stage::Importing
                && matches!(phase, Phase::Staging { .. })
        } else {
            matches!(phase, Phase::Staging { .. } | Phase::Serving)
        }
    }

    fn admit_import(&self, next: &mut World, generation: u8, group: usize) -> Option<()> {
        require(next.network.imports & group_bit(generation, group) != 0)?;
        let destination = next.ledger.destinations[usize::from(generation - 1)];
        require(self.process_up(next, destination) && self.import_open(next, destination, group))?;
        let floor_guard = self.guarded(Guard::GenerationFloor);
        let progress_guard = self.guarded(Guard::ProgressAfterData);
        let cut = next.cut(generation, group);
        let state = next.group_mut(destination, group);
        require(state.in_flight.is_none() && (generation > state.floor || !floor_guard))?;
        state.in_flight = Some((generation, cut));
        if !progress_guard {
            state.progress = state.progress.max(generation);
        }
        Some(())
    }

    /// A completion that finds the import phase closed is confined to
    /// unreachable staging and changes nothing visible.
    fn complete_import(&self, next: &mut World, deployment: u8, group: usize) -> Option<()> {
        let (generation, cut) = next.group(deployment, group).in_flight?;
        require(self.process_up(next, deployment))?;
        let open = self.import_open(next, deployment, group) && cut == next.cut(generation, group);
        let state = next.group_mut(deployment, group);
        state.in_flight = None;
        if open {
            state.content = cut;
            state.progress = state.progress.max(generation);
            if self.spec.shared_object && group == 0 {
                next.object.destination_reference = true;
            }
        }
        Some(())
    }

    fn close_imports(&self, next: &mut World) -> Option<()> {
        let generation = next.generation;
        let destination = next.destination();
        let drained = (0..GROUPS).all(|group| {
            let state = next.group(destination, group);
            state.progress >= generation && state.in_flight.is_none()
        });
        require(
            next.metadata.manifest
                && drained
                && self.process_up(next, destination)
                && *next.target(destination)
                    == (Target {
                        stage: Stage::Importing,
                        generation,
                    }),
        )?;
        next.target_mut(destination).stage = Stage::Closed;
        Some(())
    }

    fn dispatch_restart(&self, next: &mut World) -> Option<()> {
        let term = next.coordinator.term;
        require(
            self.spec.dispatch
                && next.coordinator.up
                && next.process.up
                && !next.process.restarted
                && next.coordinator.dispatched != Some(term)
                && next.target(next.destination()).stage == Stage::Closed,
        )?;
        next.network.stops |= stop_bit(term, next.process.boot);
        next.coordinator.dispatched = Some(term);
        Some(())
    }

    fn deliver_stop(&self, next: &mut World, term: u8, boot: u8) -> Option<()> {
        require(next.network.stops & stop_bit(term, boot) != 0 && next.process.up)?;
        let current = term == next.coordinator.term && boot == next.process.boot;
        require(current || !self.guarded(Guard::DispatchFenced))?;
        stop_target(next);
        if !current {
            let _ = next
                .ledger
                .breach
                .get_or_insert(Violation::StaleDispatchStopped { term, boot });
        }
        Some(())
    }

    fn crash_target(&self, next: &mut World) -> Option<()> {
        require(self.spec.dispatch && next.process.up && next.budget.target_crashes > 0)?;
        next.budget.target_crashes -= 1;
        stop_target(next);
        Some(())
    }

    fn start_target(&self, next: &mut World, bounded: &mut bool) -> Option<()> {
        require(self.spec.dispatch && !next.process.up)?;
        if next.process.boot + 1 >= STOP_SLOTS {
            *bounded = true;
            return None;
        }
        next.process.up = true;
        next.process.boot += 1;
        if next.target(next.destination()).stage == Stage::Closed {
            next.process.restarted = true;
        }
        Some(())
    }

    fn prepare(&self, next: &mut World) -> Option<()> {
        let destination = next.destination();
        require(
            *next.target(destination)
                == (Target {
                    stage: Stage::Closed,
                    generation: next.generation,
                })
                && self.process_up(next, destination)
                && (!self.spec.dispatch || next.process.restarted),
        )?;
        next.target_mut(destination).stage = Stage::Prepared;
        Some(())
    }

    /// The primary of a view commits once a write quorum of that view holds
    /// its entry, or announces a commitment it already knows, as its commit
    /// number does. Without the guard only the proposer of the view commits,
    /// so a decision recovered by a view change never commits again.
    fn commit(&self, next: &mut World, voter: usize) -> Option<()> {
        let primary = next.metadata.voters[voter];
        let decision = primary.entry?;
        let view = primary.view;
        require(
            primary.status == VoterStatus::Up
                && is_primary(voter, view)
                && primary.log_view == view
                && next.metadata.commits & (1 << view) == 0,
        )?;
        let holders = next
            .metadata
            .voters
            .iter()
            .filter(|other| other.entry == Some(decision) && other.log_view == view)
            .count();
        let proposed_here = next.metadata.prepares & prepare_bit(view, decision) != 0;
        require(
            (holders >= QUORUM || primary.commit_known)
                && (proposed_here || self.guarded(Guard::RecoverCommittedDecision)),
        )?;
        next.metadata.voters[voter].commit_known = true;
        next.metadata.commits |= 1 << view;
        Some(())
    }

    /// A view change between two live voters. The new primary takes the log
    /// with the highest log view, as the production merge does.
    fn elect(
        &self,
        next: &mut World,
        primary: usize,
        partner: usize,
        bounded: &mut bool,
    ) -> Option<()> {
        let voters = next.metadata.voters;
        let (leader, other) = (voters[primary], voters[partner]);
        require(
            primary != partner
                && leader.status == VoterStatus::Up
                && other.status == VoterStatus::Up,
        )?;
        let suspicion = incumbent_serves(next, primary, partner);
        require(!suspicion || next.budget.suspicions > 0)?;
        let view = next_view_led_by(leader.view.max(other.view), primary);
        if view > self.spec.bounds.views {
            *bounded = true;
            return None;
        }
        if suspicion {
            next.budget.suspicions -= 1;
        }
        let entry = match leader.log_view.cmp(&other.log_view) {
            std::cmp::Ordering::Greater => leader.entry,
            std::cmp::Ordering::Less => other.entry,
            std::cmp::Ordering::Equal => leader.entry.or(other.entry),
        };
        let transfer = self.guarded(Guard::RecoverCommittedDecision);
        let known_by_either = [leader, other]
            .iter()
            .any(|voter| voter.commit_known && voter.entry == entry);
        for index in [primary, partner] {
            let state = &mut next.metadata.voters[index];
            let kept = state.commit_known && state.entry == entry;
            state.view = view;
            state.log_view = view;
            state.entry = entry;
            state.pending = None;
            state.commit_known = kept || (transfer && known_by_either);
        }
        Some(())
    }

    /// State transfer from the primary of the highest serving view, carrying
    /// its commit knowledge only when the guard allows recovery.
    fn repair(&self, next: &mut World, voter: usize) -> Option<()> {
        let (leader_index, leader) = next
            .metadata
            .voters
            .iter()
            .enumerate()
            .filter(|(index, other)| {
                other.status == VoterStatus::Up && is_primary(*index, other.view)
            })
            .max_by_key(|(_, other)| other.view)
            .map(|(index, other)| (index, *other))?;
        let transfer = self.guarded(Guard::RecoverCommittedDecision);
        let state = &mut next.metadata.voters[voter];
        require(
            voter != leader_index && state.status == VoterStatus::Up && state.view < leader.view,
        )?;
        let kept = state.commit_known && state.entry == leader.entry;
        state.view = leader.view;
        state.log_view = leader.view;
        state.entry = leader.entry;
        state.pending = None;
        state.commit_known = kept || (transfer && leader.commit_known);
        Some(())
    }

    /// Without the guard, the source metadata applies a later Abort over an
    /// applied Grant, as if the prior decision were not checked at apply.
    fn late_abort(&self, next: &mut World) -> Option<()> {
        let applied_grant =
            next.metadata.voters.iter().any(|voter| {
                voter.status == VoterStatus::Up && voter.applied == Some(Decision::Grant)
            });
        require(
            !self.guarded(Guard::GrantFinal)
                && next.budget.late_aborts > 0
                && next.requested(next.generation, Decision::Abort)
                && applied_grant,
        )?;
        next.budget.late_aborts -= 1;
        for voter in &mut next.metadata.voters {
            if voter.status != VoterStatus::Lost && voter.applied == Some(Decision::Grant) {
                voter.applied = Some(Decision::Abort);
            }
        }
        Some(())
    }

    fn collect_signature(&self, next: &mut World, voter: usize, decision: Decision) -> Option<()> {
        let state = next.metadata.voters[voter];
        let applied = state.applied == Some(decision);
        let prepared = state.entry == Some(decision) && !self.guarded(Guard::SignAppliedDecision);
        // The guarded certificate names voters, so a signature from a later boot adds nothing.
        let boot = if self.guarded(Guard::DistinctSigners) {
            0
        } else {
            usize::from(state.boot)
        };
        let bit = signature_bit(voter, boot, decision);
        require(
            next.coordinator.up
                && next.coordinator.archive.is_none()
                && state.status == VoterStatus::Up
                && (applied || prepared)
                && next.coordinator.signatures & bit == 0,
        )?;
        next.coordinator.signatures |= bit;
        if !applied {
            let _ = next
                .ledger
                .promise
                .get_or_insert(Violation::SignedWithoutApplying { voter });
        }
        Some(())
    }

    fn archive(&self, next: &mut World, decision: Decision) -> Option<()> {
        let counted = next.signers(decision, !self.guarded(Guard::DistinctSigners));
        let needed = if self.guarded(Guard::SignerQuorum) {
            QUORUM
        } else {
            VOTERS
        };
        require(next.coordinator.up && next.coordinator.archive.is_none() && counted >= needed)?;
        next.coordinator.archive = Some(decision);
        let distinct = next.signers(decision, false);
        if distinct < QUORUM {
            let _ = next
                .ledger
                .promise
                .get_or_insert(Violation::CertificateBelowQuorum { distinct });
        }
        Some(())
    }

    fn conclude_on_timeout(&self, next: &mut World) -> Option<()> {
        require(
            !self.guarded(Guard::AbortNeedsProof)
                && next.coordinator.up
                && !next.coordinator.inferred_abort
                && next.coordinator.archive.is_none()
                && next.budget.timeouts > 0
                && next.requested(next.generation, Decision::Grant),
        )?;
        next.budget.timeouts -= 1;
        next.coordinator.inferred_abort = true;
        Some(())
    }

    fn abort_evidence(&self, world: &World) -> bool {
        world.coordinator.archive == Some(Decision::Abort)
            || (!self.guarded(Guard::AbortNeedsProof) && world.coordinator.inferred_abort)
    }

    fn cancel(&self, next: &mut World, group: usize) -> Option<()> {
        let generation = next.generation;
        let source = next.source();
        let phase = next.group(source, group).phase;
        require(
            next.coordinator.up
                && !next.coordinator.cancelled[group]
                && self.abort_evidence(next)
                && (phase == Phase::Serving || phase == (Phase::Sealed { generation })),
        )?;
        next.coordinator.cancelled[group] = true;
        next.ledger.cancelled[next.slot()][group] = true;
        let tombstone = self.guarded(Guard::CancellationTombstone);
        let state = next.group_mut(source, group);
        if phase == (Phase::Sealed { generation }) {
            state.phase = Phase::Cancelled { generation };
        }
        if tombstone {
            state.floor = generation;
            state.disposition = Disposition::Aborted;
        }
        Some(())
    }

    fn select_source(&self, next: &mut World) -> Option<()> {
        require(
            next.coordinator.up
                && next.record.selection == Selection::Reserved
                && next.record.generation == next.generation
                && next
                    .coordinator
                    .cancelled
                    .iter()
                    .all(|cancelled| *cancelled)
                && self.abort_evidence(next),
        )?;
        next.record.selection = Selection::Source;
        Some(())
    }

    fn reprovision_externally(&self, next: &mut World) -> Option<()> {
        let generation = next.generation;
        let destination = next.destination();
        let stage = next.target(destination).stage;
        require(
            next.coordinator.up
                && self.abort_evidence(next)
                && ((!self.guarded(Guard::AbortNeedsProof) && next.coordinator.inferred_abort)
                    || (next.generation < self.spec.generations
                        && next.record.selection == Selection::Source
                        && next.ledger.committed[next.slot()] == Some(Decision::Abort)
                        && attempt_complete(next)))
                && matches!(stage, Stage::Importing | Stage::Closed | Stage::Prepared),
        )?;
        for group in 0..GROUPS {
            let staging = next.group_mut(destination, group);
            staging.phase = Phase::Absent;
            staging.content = Content::EMPTY;
            staging.in_flight = None;
            staging.progress = 0;
            staging.floor = generation;
            staging.disposition = Disposition::Undecided;
        }
        next.target_mut(destination).stage = Stage::Reprovisioned;
        if next.ledger.committed[next.slot()] == Some(Decision::Grant) {
            let _ = next
                .ledger
                .breach
                .get_or_insert(Violation::StagingReclaimedAfterGrant);
        }
        Some(())
    }

    /// A delivered proof. A repeat returns the original receipt, or without
    /// the guard reinstalls the cut over whatever the destination wrote since.
    fn accept(&self, next: &mut World, generation: u8) -> Option<()> {
        let destination = next.ledger.destinations[usize::from(generation - 1)];
        let target = *next.target(destination);
        let selected = next.record
            == Record {
                selection: Selection::Target,
                generation,
            };
        require(
            next.network.proofs & (1 << (generation - 1)) != 0
                && target.generation == generation
                && self.process_up(next, destination)
                && (selected || !self.guarded(Guard::AcceptAfterSelection)),
        )?;
        match target.stage {
            Stage::Prepared => {
                next.target_mut(destination).stage = Stage::Accepted;
                if !selected {
                    let _ = next
                        .ledger
                        .breach
                        .get_or_insert(Violation::AcceptedWithoutSelection { generation });
                }
            }
            Stage::Accepted | Stage::Opened => {
                require(!self.guarded(Guard::GrantReplayIdempotent))?;
                for group in 0..GROUPS {
                    let cut = next.cut(generation, group);
                    next.group_mut(destination, group).content = cut;
                }
            }
            Stage::Idle | Stage::Importing | Stage::Closed | Stage::Reprovisioned => return None,
        }
        Some(())
    }

    fn open(&self, next: &mut World) -> Option<()> {
        let destination = next.destination();
        require(
            *next.target(destination)
                == (Target {
                    stage: Stage::Accepted,
                    generation: next.generation,
                })
                && self.process_up(next, destination),
        )?;
        next.target_mut(destination).stage = Stage::Opened;
        next.ledger.owner = destination;
        Some(())
    }

    /// Each group verifies its own installation receipt before serving. The
    /// ledger checks the opening against the source history independently.
    fn open_group(&self, next: &mut World, group: usize) -> Option<()> {
        let generation = next.generation;
        let destination = next.destination();
        let state = *next.group(destination, group);
        require(
            next.target(destination).stage == Stage::Opened
                && state.phase == (Phase::Staging { generation })
                && state.progress >= generation
                && self.process_up(next, destination),
        )?;
        next.group_mut(destination, group).phase = Phase::Serving;
        let slot = next.slot();
        let authorized = next.ledger.sealed[slot].iter().all(|sealed| *sealed)
            && next.record
                == Record {
                    selection: Selection::Target,
                    generation,
                }
            && next.coordinator.archive == Some(Decision::Grant)
            && next.ledger.committed[slot] == Some(Decision::Grant);
        if state.content != next.cut(generation, group) {
            let _ = next
                .ledger
                .breach
                .get_or_insert(Violation::OpenedWithoutEquivalence { group });
        } else if !authorized {
            let _ = next
                .ledger
                .breach
                .get_or_insert(Violation::OpenedWithoutPrerequisites { group });
        }
        Some(())
    }

    fn verify_target(&self, next: &mut World) -> Option<()> {
        let destination = next.destination();
        require(
            next.coordinator.up
                && !next.coordinator.verified
                && next.record.selection == Selection::Target
                && self.process_up(next, destination)
                && next.target(destination).stage == Stage::Opened
                && (0..GROUPS).all(|group| next.group(destination, group).phase == Phase::Serving),
        )?;
        next.coordinator.verified = true;
        Some(())
    }

    fn retire_source(&self, next: &mut World, group: usize) -> Option<()> {
        let generation = next.generation;
        let source = next.source();
        require(
            next.coordinator.up
                && next.record
                    == Record {
                        selection: Selection::Target,
                        generation,
                    }
                && next.group(source, group).phase == (Phase::Granted { generation })
                && (next.coordinator.verified || !self.guarded(Guard::RetireAfterVerification)),
        )?;
        let state = next.group_mut(source, group);
        state.phase = Phase::Retired;
        state.content = Content::EMPTY;
        if self.spec.shared_object && group == 0 && next.object.source_reference {
            next.object.source_reference = false;
            if !next.object.destination_reference || !self.guarded(Guard::EraseUnreferenced) {
                next.object.present = false;
            }
        }
        Some(())
    }

    /// A restart drops in-flight import writes and rebuilds the phase from the
    /// durable floor and disposition. Without the disposition, a floor alone
    /// reads as an aborted attempt and the group serves again.
    fn restart_group(&self, next: &mut World, deployment: u8, group: usize) -> Option<()> {
        require(next.budget.group_restarts > 0)?;
        let state = next.group_mut(deployment, group);
        let source_phase = matches!(
            state.phase,
            Phase::Granted { .. } | Phase::Sealed { .. } | Phase::Cancelled { .. }
        );
        require(state.in_flight.is_some() || source_phase)?;
        state.in_flight = None;
        if source_phase {
            if (matches!(state.disposition, Disposition::Sealed { .. })
                && !self.guarded(Guard::RestoreSeal))
                || (state.disposition == Disposition::Granted
                    && !self.guarded(Guard::DispositionWithFloor))
            {
                state.disposition = Disposition::Undecided;
            }
            state.phase = match state.disposition {
                Disposition::Sealed { generation } => Phase::Sealed { generation },
                Disposition::Granted => Phase::Granted {
                    generation: state.floor,
                },
                Disposition::Aborted => Phase::Cancelled {
                    generation: state.floor,
                },
                Disposition::Undecided => Phase::Serving,
            };
        }
        next.budget.group_restarts -= 1;
        Some(())
    }

    fn start_restored_image(&self, next: &mut World, disk: u8) -> Option<()> {
        require(next.restored == Restored::Absent && next.budget.restores > 0)?;
        next.budget.restores -= 1;
        next.restored = restore_image(
            next.record,
            next.generation,
            next.source(),
            disk,
            self.guarded(Guard::RestoreNeedsRecord),
        );
        Some(())
    }

    /// Retry after external reprovisioning on Abort or move out of the opened destination after Grant.
    fn reserve(&self, next: &mut World) -> Option<()> {
        require(
            next.generation < self.spec.generations
                && next.coordinator.up
                && attempt_complete(next),
        )?;
        let (source, destination) = if next.record.selection == Selection::Source {
            require(next.target(next.destination()).stage == Stage::Reprovisioned)?;
            (ORIGINAL, FIRST_DESTINATION)
        } else {
            (FIRST_DESTINATION, SECOND_DESTINATION)
        };
        let generation = next.generation + 1;
        let slot = usize::from(generation - 1);
        next.generation = generation;
        next.ledger.sources[slot] = source;
        next.ledger.destinations[slot] = destination;
        for group in 0..GROUPS {
            next.ledger.cuts[slot][group] = next.group(source, group).content;
            let state = next.group_mut(destination, group);
            state.phase = Phase::Staging { generation };
            state.content = Content::EMPTY;
            state.in_flight = None;
            state.progress = 0;
        }
        *next.target_mut(destination) = Target {
            stage: Stage::Importing,
            generation,
        };
        next.record = Record {
            selection: Selection::Reserved,
            generation,
        };
        let voters = next.metadata.voters;
        next.metadata = Metadata::FRESH;
        if source == ORIGINAL {
            for (fresh, kept) in next.metadata.voters.iter_mut().zip(voters) {
                *fresh = Voter {
                    status: kept.status,
                    boot: kept.boot,
                    view: kept.view,
                    log_view: kept.view,
                    ..Voter::FRESH
                };
            }
        }
        next.coordinator.signatures = 0;
        next.coordinator.archive = None;
        next.coordinator.intent = None;
        next.coordinator.verified = false;
        next.coordinator.inferred_abort = false;
        next.coordinator.cancelled = [false; GROUPS];
        next.coordinator.dispatched = None;
        next.process.restarted = false;
        next.network.imports |= generation_bits(generation);
        Some(())
    }
}

/// Faults stop in the progress check. An election is a fault only while
/// the incumbent primary still serves, which is the stable leadership assumption.
#[must_use]
pub fn is_fault(world: &World, action: Action) -> bool {
    match action {
        Action::CrashVoter { .. }
        | Action::LoseVoter { .. }
        | Action::CrashCoordinator
        | Action::CrashTarget
        | Action::RestartGroup { .. }
        | Action::StartRestoredImage { .. }
        | Action::ConcludeOnTimeout
        | Action::LateAbort => true,
        Action::Elect { primary, partner } => incumbent_serves(world, primary, partner),
        Action::StartSealing
        | Action::Seal { .. }
        | Action::CommitManifest
        | Action::AdmitImport { .. }
        | Action::CompleteImport { .. }
        | Action::CloseImports
        | Action::DispatchRestart
        | Action::DeliverStop { .. }
        | Action::StartTarget
        | Action::Prepare
        | Action::ExpirePause
        | Action::RequestDecision { .. }
        | Action::DeliverCompetingDecision { .. }
        | Action::Propose { .. }
        | Action::SyncVoter { .. }
        | Action::Replicate { .. }
        | Action::Commit { .. }
        | Action::LearnCommit { .. }
        | Action::Apply { .. }
        | Action::Repair { .. }
        | Action::RestartVoter { .. }
        | Action::CollectSignature { .. }
        | Action::Archive { .. }
        | Action::Cancel { .. }
        | Action::SelectSource
        | Action::Resume { .. }
        | Action::ReprovisionExternally
        | Action::SelectTarget
        | Action::SendProof
        | Action::Accept { .. }
        | Action::Open
        | Action::OpenGroup { .. }
        | Action::RecordGrant { .. }
        | Action::Write { .. }
        | Action::VerifyTarget
        | Action::RetireSource { .. }
        | Action::TakeOver
        | Action::Reserve => false,
    }
}

/// After Abort the source serves writes with destination staging isolated.
/// After Grant the destination serves with the source retired, even if clients have not written yet.
#[must_use]
pub fn attempt_complete(world: &World) -> bool {
    let source = world.source();
    let destination = world.destination();
    let written = world.ledger.acknowledged[world.slot()];
    if !world.decided() {
        return false;
    }
    match world.record.selection {
        Selection::Source => {
            written == Some(source)
                && (0..GROUPS).all(|group| world.group(source, group).phase == Phase::Serving)
        }
        Selection::Target => {
            world.target(destination).stage == Stage::Opened
                && (0..GROUPS).all(|group| {
                    world.group(destination, group).phase == Phase::Serving
                        && world.group(source, group).phase == Phase::Retired
                })
        }
        Selection::Reserved => false,
    }
}

/// The primary of `view` among three voters.
#[must_use]
pub const fn is_primary(voter: usize, view: u8) -> bool {
    view as usize % VOTERS == voter
}

/// The incumbent of the highest view either participant knows is up, so
/// the election needs a suspicion.
fn incumbent_serves(world: &World, primary: usize, partner: usize) -> bool {
    let voters = &world.metadata.voters;
    let highest = voters[primary].view.max(voters[partner].view);
    let incumbent = voters[usize::from(highest) % VOTERS];
    incumbent.status == VoterStatus::Up && incumbent.view == highest
}

/// The first view above `highest` that `primary` leads.
const fn next_view_led_by(highest: u8, primary: usize) -> u8 {
    let mut view = highest + 1;
    while !is_primary(primary, view) {
        view += 1;
    }
    view
}

fn candidates(world: &World) -> Vec<Action> {
    let mut actions = Vec::with_capacity(128);
    actions.extend([
        Action::StartSealing,
        Action::CommitManifest,
        Action::CloseImports,
        Action::DispatchRestart,
        Action::CrashTarget,
        Action::StartTarget,
        Action::Prepare,
        Action::LateAbort,
        Action::ConcludeOnTimeout,
        Action::SelectSource,
        Action::ReprovisionExternally,
        Action::SelectTarget,
        Action::SendProof,
        Action::Open,
        Action::VerifyTarget,
        Action::StartRestoredImage {
            disk: RESTORED_DISK,
        },
        Action::StartRestoredImage {
            disk: world.source(),
        },
        Action::CrashCoordinator,
        Action::TakeOver,
        Action::Reserve,
    ]);
    for generation in 1..=world.generation {
        actions.push(Action::Accept { generation });
        for group in 0..GROUPS {
            actions.push(Action::Seal { generation, group });
            actions.push(Action::AdmitImport { generation, group });
        }
    }
    for group in 0..GROUPS {
        actions.extend([
            Action::Cancel { group },
            Action::Resume { group },
            Action::OpenGroup { group },
            Action::RecordGrant { group },
            Action::RetireSource { group },
        ]);
        for deployment in [ORIGINAL, FIRST_DESTINATION, SECOND_DESTINATION] {
            actions.push(Action::CompleteImport { deployment, group });
            actions.push(Action::RestartGroup { deployment, group });
        }
    }
    for deployment in [ORIGINAL, FIRST_DESTINATION, SECOND_DESTINATION] {
        actions.push(Action::Write { deployment });
    }
    if world.coordinator.intent == Some(Decision::Grant) && !world.coordinator.up {
        actions.push(Action::ExpirePause);
    }
    for decision in Decision::iter() {
        actions.push(if other_requested(world, decision) {
            Action::DeliverCompetingDecision { decision }
        } else {
            Action::RequestDecision { decision }
        });
        actions.push(Action::Archive { decision });
    }
    voter_actions(world, &mut actions);
    for view in 0..8u8 {
        for decision in Decision::iter() {
            if world.metadata.prepares & prepare_bit(view, decision) != 0 {
                for voter in 0..VOTERS {
                    actions.push(Action::Replicate {
                        voter,
                        view,
                        decision,
                    });
                }
            }
        }
    }
    for term in 0..STOP_SLOTS {
        for boot in 0..STOP_SLOTS {
            if world.network.stops & stop_bit(term, boot) != 0 {
                actions.push(Action::DeliverStop { term, boot });
            }
        }
    }
    actions
}

fn voter_actions(world: &World, actions: &mut Vec<Action>) {
    for (voter, state) in world.metadata.voters.iter().enumerate() {
        if state.pending.is_some() {
            actions.push(Action::SyncVoter { voter });
        }
        actions.extend([
            Action::Commit { voter },
            Action::LearnCommit { voter },
            Action::Apply { voter },
            Action::Repair { voter },
            Action::CrashVoter { voter },
            Action::RestartVoter { voter },
            Action::LoseVoter { voter },
        ]);
        for decision in Decision::iter() {
            actions.push(Action::Propose { voter, decision });
            actions.push(Action::CollectSignature { voter, decision });
        }
        for partner in 0..VOTERS {
            if partner != voter {
                actions.push(Action::Elect {
                    primary: voter,
                    partner,
                });
            }
        }
    }
}

/// Recomputes which decision is durable on a write quorum of one view. Two
/// different such decisions contradict the source history.
fn settle(world: &mut World) {
    let slot = world.slot();
    for decision in Decision::iter() {
        let durable = world.metadata.voters.iter().any(|holder| {
            holder.entry == Some(decision)
                && world
                    .metadata
                    .voters
                    .iter()
                    .filter(|other| {
                        other.entry == Some(decision) && other.log_view == holder.log_view
                    })
                    .count()
                    >= QUORUM
        });
        if !durable {
            continue;
        }
        match world.ledger.committed[slot] {
            None => world.ledger.committed[slot] = Some(decision),
            Some(committed) if committed != decision => {
                let _ = world
                    .ledger
                    .breach
                    .get_or_insert(Violation::ConflictingDecisions);
            }
            Some(_) => {}
        }
    }
}

const fn require(condition: bool) -> Option<()> {
    if condition { Some(()) } else { None }
}

fn start_sealing(next: &mut World) -> Option<()> {
    let generation = next.generation;
    require(
        next.coordinator.up
            && !next.metadata.sealing
            && !next.decided()
            && next.ledger.committed[next.slot()].is_none(),
    )?;
    next.metadata.sealing = true;
    next.network.seals |= generation_bits(generation);
    Some(())
}

fn stop_target(next: &mut World) {
    next.process.up = false;
    next.coordinator.verified = false;
    let destination = next.destination();
    for group in 0..GROUPS {
        next.group_mut(destination, group).in_flight = None;
    }
}

const fn other_requested(world: &World, decision: Decision) -> bool {
    world.requested(
        world.generation,
        match decision {
            Decision::Abort => Decision::Grant,
            Decision::Grant => Decision::Abort,
        },
    )
}

fn request_decision(next: &mut World, decision: Decision) -> Option<()> {
    let generation = next.generation;
    let destination = next.destination();
    let ready = match decision {
        Decision::Abort => next.coordinator.archive.is_none(),
        Decision::Grant => {
            next.process.up
                && next.metadata.manifest
                && next.target(destination).stage == Stage::Prepared
        }
    };
    require(
        next.coordinator.up && !next.decided() && ready && !next.requested(generation, decision),
    )?;
    next.network.requests |= decision_bit(generation, decision);
    Some(())
}

/// The primary of its view validates the request and prepares it in its log.
fn propose(next: &mut World, voter: usize, decision: Decision) -> Option<()> {
    let valid = next.requested(next.generation, decision)
        && (decision == Decision::Abort || next.metadata.manifest);
    let state = &mut next.metadata.voters[voter];
    require(
        valid
            && state.status == VoterStatus::Up
            && is_primary(voter, state.view)
            && state.entry.is_none(),
    )?;
    let view = state.view;
    state.entry = Some(decision);
    state.log_view = view;
    next.metadata.prepares |= prepare_bit(view, decision);
    Some(())
}

fn replicate(
    next: &mut World,
    voter: usize,
    view: u8,
    decision: Decision,
    volatile: bool,
) -> Option<()> {
    require(next.metadata.prepares & prepare_bit(view, decision) != 0)?;
    let state = &mut next.metadata.voters[voter];
    require(state.status == VoterStatus::Up && state.view == view && state.entry.is_none())?;
    require(state.pending.is_none())?;
    if volatile {
        state.pending = Some(decision);
    } else {
        state.entry = Some(decision);
    }
    state.log_view = view;
    Some(())
}

fn learn_commit(next: &mut World, voter: usize) -> Option<()> {
    let commits = next.metadata.commits;
    let state = &mut next.metadata.voters[voter];
    require(
        state.status == VoterStatus::Up
            && !state.commit_known
            && state.entry.is_some()
            && state.log_view == state.view
            && commits & (1 << state.view) != 0,
    )?;
    state.commit_known = true;
    Some(())
}

fn apply_decision(next: &mut World, voter: usize) -> Option<()> {
    let state = &mut next.metadata.voters[voter];
    require(state.status == VoterStatus::Up && state.commit_known && state.applied.is_none())?;
    state.applied = state.entry;
    Some(())
}

fn crash_voter(next: &mut World, voter: usize) -> Option<()> {
    require(next.budget.voter_crashes > 0)?;
    let state = &mut next.metadata.voters[voter];
    require(state.status == VoterStatus::Up)?;
    state.status = VoterStatus::Down;
    state.pending = None;
    state.commit_known = state.applied.is_some();
    next.budget.voter_crashes -= 1;
    Some(())
}

fn restart_voter(next: &mut World, voter: usize, bounded: &mut bool) -> Option<()> {
    let state = &mut next.metadata.voters[voter];
    require(state.status == VoterStatus::Down)?;
    if usize::from(state.boot) + 1 >= VOTER_BOOTS {
        *bounded = true;
        return None;
    }
    state.status = VoterStatus::Up;
    state.boot += 1;
    Some(())
}

fn lose_voter(next: &mut World, voter: usize) -> Option<()> {
    require(next.budget.voter_losses > 0)?;
    let state = &mut next.metadata.voters[voter];
    require(state.status != VoterStatus::Lost)?;
    state.status = VoterStatus::Lost;
    next.budget.voter_losses -= 1;
    Some(())
}

fn resume(next: &mut World, group: usize) -> Option<()> {
    let generation = next.generation;
    let source = next.source();
    require(
        next.record
            == Record {
                selection: Selection::Source,
                generation,
            },
    )?;
    let state = next.group_mut(source, group);
    require(state.phase == Phase::Cancelled { generation })?;
    state.phase = Phase::Serving;
    Some(())
}

fn select_target(next: &mut World) -> Option<()> {
    require(
        next.coordinator.up
            && next.record.selection == Selection::Reserved
            && next.coordinator.archive == Some(Decision::Grant),
    )?;
    next.record.selection = Selection::Target;
    Some(())
}

fn send_proof(next: &mut World) -> Option<()> {
    let bit = 1 << (next.generation - 1);
    require(
        next.coordinator.up
            && next.coordinator.archive == Some(Decision::Grant)
            && next.network.proofs & bit == 0,
    )?;
    next.network.proofs |= bit;
    Some(())
}

/// The source group learns the applied Grant from its metadata and keeps
/// only the constant-size floor and disposition.
fn record_grant(next: &mut World, group: usize) -> Option<()> {
    let generation = next.generation;
    let source = next.source();
    let applied =
        next.metadata.voters.iter().any(|voter| {
            voter.status != VoterStatus::Lost && voter.applied == Some(Decision::Grant)
        });
    let state = next.group_mut(source, group);
    require(applied && state.phase == Phase::Sealed { generation })?;
    state.phase = Phase::Granted { generation };
    state.floor = generation;
    state.disposition = Disposition::Granted;
    Some(())
}

/// One write during capture and an application write after the decision.
fn write(next: &mut World, deployment: u8, capture: bool, bounded: &mut bool) -> Option<()> {
    let generation = next.generation;
    let slot = next.slot();
    require(next.group(deployment, 0).phase == Phase::Serving)?;
    if !next.decided() {
        let bit = 1 << slot;
        require(
            capture
                && deployment == next.source()
                && !next.metadata.sealing
                && next.ledger.captured & bit == 0,
        )?;
        next.group_mut(deployment, 0).content.captured |= bit;
        next.ledger.captured |= bit;
        return Some(());
    }
    require(next.ledger.acknowledged[slot].is_none())?;
    if !next.group_mut(deployment, 0).content.append(Write {
        deployment,
        generation,
    }) {
        *bounded = true;
        return None;
    }
    next.ledger.acknowledged[slot] = Some(deployment);
    if deployment != next.ledger.owner {
        let _ = next
            .ledger
            .breach
            .get_or_insert(Violation::AcknowledgedByNonOwner { deployment });
    }
    Some(())
}

fn crash_coordinator(next: &mut World) -> Option<()> {
    require(next.coordinator.up && next.budget.coordinator_crashes > 0)?;
    next.budget.coordinator_crashes -= 1;
    next.coordinator.up = false;
    next.coordinator.verified = false;
    if next.coordinator.archive.is_none() {
        next.coordinator.signatures = 0;
    }
    next.coordinator.inferred_abort = false;
    Some(())
}

/// A new owner takes over under the next term and resumes from the journal.
fn take_over(next: &mut World, bounded: &mut bool, resume_pending_grant: bool) -> Option<()> {
    require(!next.coordinator.up)?;
    let needs_source_files = next.coordinator.archive.is_none()
        && match next.coordinator.intent {
            Some(Decision::Abort) => false,
            Some(Decision::Grant) => !resume_pending_grant,
            None => true,
        };
    require(
        !needs_source_files
            || next
                .metadata
                .voters
                .iter()
                .all(|voter| voter.status != VoterStatus::Lost),
    )?;
    if next.coordinator.term + 1 >= STOP_SLOTS {
        *bounded = true;
        return None;
    }
    next.coordinator.up = true;
    next.coordinator.term += 1;
    Some(())
}

/// Every deployment owns its own disk. The restored copy is a fourth disk.
const RESTORED_DISK: u8 = 3;

pub fn restore_image(
    record: Record,
    generation: u8,
    source: u8,
    disk: u8,
    guarded: bool,
) -> Restored {
    if record.selection == Selection::Source && record.generation == generation && source == disk {
        Restored::Source
    } else if !guarded {
        Restored::Serving
    } else {
        Restored::Isolated
    }
}
