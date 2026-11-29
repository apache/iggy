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

use std::collections::{BTreeSet, HashMap, VecDeque};
use strum::{Display, EnumIter};

/// Index of the metadata group, which owns the operation record.
pub const METADATA: usize = 0;
/// Groups the coordinator moves in one operation: metadata and one partition.
pub const GROUPS: usize = 2;

/// A coordinator safety check, disabled alone to show the search finds the
/// error it prevents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum CoordinatorGuard {
    /// After a restart the coordinator rebuilds each phase from the proposals
    /// its durable record says it may have sent, then from what groups commit.
    DeriveFromRecord,
    /// A revision retargets or cancels only a group with no possibly delivered proposal.
    ReviseOnlyUnstarted,
    /// The metadata handover record carries the operation record into the target group.
    RecordCrossesHandover,
    /// A group commits a proposal only at a revision its recovery has not fenced.
    RevisionFence,
}

/// One handover proposal as the coordinator sends it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Proposal {
    pub target: u8,
    pub revision: u8,
}

/// What a group's own log says about its transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GroupPhase {
    Idle,
    /// The proposal reached the log uncommitted. Only the group's recovery settles it.
    Proposed {
        target: u8,
        revision: u8,
    },
    Committed {
        target: u8,
    },
    Confirmed {
        target: u8,
    },
    Retired {
        target: u8,
    },
}

/// The operation as the metadata log records it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperationRecord {
    pub revision: u8,
    /// Target configuration per group, `None` once cancelled.
    pub targets: [Option<u8>; GROUPS],
    /// The proposal each group may have received, written before it is sent.
    pub proposals: [Option<Proposal>; GROUPS],
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoordinatorWorld {
    pub groups: [GroupPhase; GROUPS],
    /// Lowest proposal revision each group can still commit, raised durably by
    /// the group's recovery when it settles a proposal as absent.
    pub fences: [u8; GROUPS],
    /// Proposals sent by group. Any of them can arrive late, twice or never.
    pub network: BTreeSet<(usize, Proposal)>,
    /// Committed operation record in the source metadata group, while it serves.
    pub source_record: Option<OperationRecord>,
    /// Record the target metadata group holds after its handover.
    pub target_record: Option<OperationRecord>,
    /// The coordinator's volatile view, rebuilt after a restart.
    pub cache: Option<[GroupPhase; GROUPS]>,
    pub coordinator_up: bool,
    pub crashes: u8,
    pub revisions: u8,
    pub resolutions: u8,
    /// Groups that ever committed, with the target they committed.
    pub committed_targets: [Option<u8>; GROUPS],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoordinatorAction {
    Propose { group: usize },
    Deliver { group: usize, proposal: Proposal },
    Commit { group: usize },
    Discard { group: usize },
    Resolve { group: usize },
    Confirm { group: usize },
    Retire { group: usize },
    Observe { group: usize },
    Revise { group: usize },
    Cancel { group: usize },
    Crash,
    Restart,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordinatorViolation {
    /// A group committed one target, then another.
    TwoTargets { group: usize },
    /// The record cancels or retargets a group that committed.
    RecordContradictsGroup { group: usize },
}

pub struct CoordinatorReport {
    pub states: usize,
    pub transitions: usize,
    pub violation: Option<(CoordinatorViolation, Vec<CoordinatorAction>)>,
    pub dead_ends: usize,
    pub dead_end_trace: Option<Vec<CoordinatorAction>>,
    pub finished: usize,
}

pub struct CoordinatorModel {
    pub disabled: Option<CoordinatorGuard>,
    pub crashes: u8,
    pub revisions: u8,
    /// Proposals whose uncertain outcome the coordinator may ask a group's recovery to settle.
    pub resolutions: u8,
}

impl CoordinatorModel {
    #[must_use]
    pub const fn initial(&self) -> CoordinatorWorld {
        let record = OperationRecord {
            revision: 0,
            targets: [Some(1); GROUPS],
            proposals: [None; GROUPS],
        };
        CoordinatorWorld {
            groups: [GroupPhase::Idle; GROUPS],
            fences: [0; GROUPS],
            network: BTreeSet::new(),
            source_record: Some(record),
            target_record: None,
            cache: Some([GroupPhase::Idle; GROUPS]),
            coordinator_up: true,
            crashes: self.crashes,
            revisions: self.revisions,
            resolutions: self.resolutions,
            committed_targets: [None; GROUPS],
        }
    }

    /// Exhaustive breadth-first search with dead-end detection. Finished
    /// states are expanded too, so a late proposal after the finish is checked.
    #[must_use]
    pub fn explore(&self) -> CoordinatorReport {
        let root = self.initial();
        let mut index: HashMap<CoordinatorWorld, usize> = HashMap::from([(root.clone(), 0)]);
        let mut worlds = vec![root];
        let mut parents: Vec<Option<(usize, CoordinatorAction)>> = vec![None];
        let mut edges: Vec<Vec<usize>> = Vec::new();
        let mut queue = VecDeque::from([0usize]);
        let mut violation = None;
        let mut transitions = 0;
        while let Some(current) = queue.pop_front() {
            while edges.len() <= current {
                edges.push(Vec::new());
            }
            if Self::violation(&worlds[current]).is_some() {
                continue;
            }
            for action in Self::actions(&worlds[current]) {
                let Some(next) = self.successor(&worlds[current], action) else {
                    continue;
                };
                transitions += 1;
                if let Some(existing) = index.get(&next) {
                    edges[current].push(*existing);
                    continue;
                }
                let id = worlds.len();
                index.insert(next.clone(), id);
                if let Some(found) = Self::violation(&next) {
                    violation.get_or_insert((found, id));
                }
                worlds.push(next);
                parents.push(Some((current, action)));
                queue.push_back(id);
                edges[current].push(id);
            }
        }
        while edges.len() < worlds.len() {
            edges.push(Vec::new());
        }
        let mut can_finish: Vec<bool> = worlds.iter().map(Self::finished).collect();
        let mut changed = true;
        while changed {
            changed = false;
            for state in 0..worlds.len() {
                if !can_finish[state] && edges[state].iter().any(|next| can_finish[*next]) {
                    can_finish[state] = true;
                    changed = true;
                }
            }
        }
        let dead: Vec<usize> = (0..worlds.len())
            .filter(|state| !can_finish[*state] && Self::violation(&worlds[*state]).is_none())
            .collect();
        let finished = worlds.iter().filter(|world| Self::finished(world)).count();
        let trace = |id: usize| {
            let mut trace = Vec::new();
            let mut current = id;
            while let Some((parent, action)) = parents[current] {
                trace.push(action);
                current = parent;
            }
            trace.reverse();
            trace
        };
        CoordinatorReport {
            states: worlds.len(),
            transitions,
            violation: violation.map(|(found, id)| (found, trace(id))),
            dead_ends: dead.len(),
            dead_end_trace: dead.first().map(|id| trace(*id)),
            finished,
        }
    }

    /// The world after `action`, or `None` when it is not enabled or changes nothing.
    #[must_use]
    pub fn successor(
        &self,
        world: &CoordinatorWorld,
        action: CoordinatorAction,
    ) -> Option<CoordinatorWorld> {
        let mut next = world.clone();
        match action {
            CoordinatorAction::Propose { group } => Self::propose(&mut next, group)?,
            CoordinatorAction::Deliver { group, proposal } => {
                if next.groups[group] != GroupPhase::Idle
                    || !next.network.contains(&(group, proposal))
                {
                    return None;
                }
                next.groups[group] = GroupPhase::Proposed {
                    target: proposal.target,
                    revision: proposal.revision,
                };
            }
            CoordinatorAction::Commit { group } => {
                let GroupPhase::Proposed { target, revision } = next.groups[group] else {
                    return None;
                };
                if self.guarded(CoordinatorGuard::RevisionFence) && revision < next.fences[group] {
                    return None;
                }
                next.groups[group] = GroupPhase::Committed { target };
                if group == METADATA {
                    let carried = self
                        .guarded(CoordinatorGuard::RecordCrossesHandover)
                        .then(|| next.source_record.clone())
                        .flatten();
                    next.target_record = carried;
                }
                next.committed_targets[group].get_or_insert(target);
            }
            CoordinatorAction::Discard { group } => {
                if !matches!(next.groups[group], GroupPhase::Proposed { .. }) {
                    return None;
                }
                next.groups[group] = GroupPhase::Idle;
            }
            CoordinatorAction::Resolve { group } => self.resolve(&mut next, group)?,
            CoordinatorAction::Confirm { group } => {
                let GroupPhase::Committed { target } = next.groups[group] else {
                    return None;
                };
                next.groups[group] = GroupPhase::Confirmed { target };
            }
            CoordinatorAction::Retire { group } => {
                let GroupPhase::Confirmed { target } = next.groups[group] else {
                    return None;
                };
                if !next.coordinator_up || Self::record_mut(&mut next).is_none() {
                    return None;
                }
                next.groups[group] = GroupPhase::Retired { target };
                next.cache.as_mut()?[group] = GroupPhase::Retired { target };
            }
            CoordinatorAction::Observe { group } => {
                let observed = next.groups[group];
                let cache = next.cache.as_mut()?;
                let settled = matches!(
                    observed,
                    GroupPhase::Committed { .. }
                        | GroupPhase::Confirmed { .. }
                        | GroupPhase::Retired { .. }
                );
                if !next.coordinator_up || !settled || cache[group] == observed {
                    return None;
                }
                cache[group] = observed;
            }
            CoordinatorAction::Revise { group } | CoordinatorAction::Cancel { group } => {
                let cache = next.cache.as_ref()?;
                if !next.coordinator_up || next.revisions == 0 {
                    return None;
                }
                if self.guarded(CoordinatorGuard::ReviseOnlyUnstarted)
                    && cache[group] != GroupPhase::Idle
                {
                    return None;
                }
                let new_target = matches!(action, CoordinatorAction::Revise { .. }).then_some(2);
                let record = Self::record_mut(&mut next)?;
                record.targets[group]?;
                record.revision += 1;
                record.targets[group] = new_target;
                next.revisions -= 1;
            }
            CoordinatorAction::Crash => {
                if !next.coordinator_up || next.crashes == 0 {
                    return None;
                }
                next.coordinator_up = false;
                next.cache = None;
                next.crashes -= 1;
            }
            CoordinatorAction::Restart => self.restart(&mut next)?,
        }
        (next != *world).then_some(next)
    }

    fn guarded(&self, guard: CoordinatorGuard) -> bool {
        self.disabled != Some(guard)
    }

    /// The record the serving metadata group holds. After the metadata group
    /// committed its move, only the target group can serve one.
    const fn record(world: &CoordinatorWorld) -> Option<&OperationRecord> {
        match world.groups[METADATA] {
            GroupPhase::Idle | GroupPhase::Proposed { .. } => world.source_record.as_ref(),
            _ => world.target_record.as_ref(),
        }
    }

    /// The record to write. Paused while the metadata group's own handover is
    /// proposed, so the cut carries a record nobody changes after it.
    const fn record_mut(world: &mut CoordinatorWorld) -> Option<&mut OperationRecord> {
        match world.groups[METADATA] {
            GroupPhase::Idle => world.source_record.as_mut(),
            GroupPhase::Proposed { .. } => None,
            _ => world.target_record.as_mut(),
        }
    }

    fn actions(world: &CoordinatorWorld) -> Vec<CoordinatorAction> {
        let mut actions = vec![CoordinatorAction::Crash, CoordinatorAction::Restart];
        for group in 0..GROUPS {
            actions.extend([
                CoordinatorAction::Propose { group },
                CoordinatorAction::Commit { group },
                CoordinatorAction::Discard { group },
                CoordinatorAction::Resolve { group },
                CoordinatorAction::Confirm { group },
                CoordinatorAction::Retire { group },
                CoordinatorAction::Observe { group },
                CoordinatorAction::Revise { group },
                CoordinatorAction::Cancel { group },
            ]);
        }
        actions.extend(
            world
                .network
                .iter()
                .map(|&(group, proposal)| CoordinatorAction::Deliver { group, proposal }),
        );
        actions
    }

    /// The proposal is recorded before it is sent, so a restart finds it.
    fn propose(next: &mut CoordinatorWorld, group: usize) -> Option<()> {
        if !next.coordinator_up || next.cache.as_ref()?[group] != GroupPhase::Idle {
            return None;
        }
        let record = Self::record_mut(next)?;
        let proposal = Proposal {
            target: record.targets[group]?,
            revision: record.revision,
        };
        record.proposals[group] = Some(proposal);
        next.network.insert((group, proposal));
        next.cache.as_mut()?[group] = GroupPhase::Proposed {
            target: proposal.target,
            revision: proposal.revision,
        };
        Some(())
    }

    /// A restarted coordinator knows only what its record holds.
    fn restart(&self, next: &mut CoordinatorWorld) -> Option<()> {
        if next.coordinator_up {
            return None;
        }
        next.coordinator_up = true;
        let mut cache = [GroupPhase::Idle; GROUPS];
        if self.guarded(CoordinatorGuard::DeriveFromRecord)
            && let Some(record) = Self::record(next)
        {
            for (phase, proposal) in cache.iter_mut().zip(record.proposals) {
                if let Some(Proposal { target, revision }) = proposal {
                    *phase = GroupPhase::Proposed { target, revision };
                }
            }
        }
        next.cache = Some(cache);
        Some(())
    }

    /// The group's recovery settles an uncertain proposal while it committed
    /// none, and durably fences every revision through the recorded one.
    fn resolve(&self, next: &mut CoordinatorWorld, group: usize) -> Option<()> {
        let uncertain = matches!(next.cache.as_ref()?[group], GroupPhase::Proposed { .. });
        if !next.coordinator_up || !uncertain || next.resolutions == 0 {
            return None;
        }
        let recorded = Self::record(next)?.proposals[group]?;
        match next.groups[group] {
            GroupPhase::Idle => {}
            GroupPhase::Proposed { revision, .. } if revision <= recorded.revision => {}
            _ => return None,
        }
        next.groups[group] = GroupPhase::Idle;
        if self.guarded(CoordinatorGuard::RevisionFence) {
            next.fences[group] = next.fences[group].max(recorded.revision + 1);
        }
        let record = Self::record_mut(next)?;
        record.proposals[group] = None;
        record.revision += 1;
        next.cache.as_mut()?[group] = GroupPhase::Idle;
        next.resolutions -= 1;
        Some(())
    }

    fn violation(world: &CoordinatorWorld) -> Option<CoordinatorViolation> {
        for group in 0..GROUPS {
            let current = match world.groups[group] {
                GroupPhase::Committed { target }
                | GroupPhase::Confirmed { target }
                | GroupPhase::Retired { target } => Some(target),
                GroupPhase::Idle | GroupPhase::Proposed { .. } => None,
            };
            if let (Some(first), Some(current)) = (world.committed_targets[group], current)
                && first != current
            {
                return Some(CoordinatorViolation::TwoTargets { group });
            }
            if let (Some(current), Some(record)) = (current, Self::record(world))
                && record.targets[group] != Some(current)
            {
                return Some(CoordinatorViolation::RecordContradictsGroup { group });
            }
        }
        None
    }

    fn finished(world: &CoordinatorWorld) -> bool {
        let Some(record) = Self::record(world) else {
            return false;
        };
        (0..GROUPS).all(|group| {
            record.targets[group].map_or(world.groups[group] == GroupPhase::Idle, |target| {
                world.groups[group] == GroupPhase::Retired { target }
            })
        })
    }
}
