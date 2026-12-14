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

use crate::actions::{Action, Model};
use crate::invariants::{Prerequisite, Violation};
use crate::spec::{Bounds, GROUPS, Guard, Spec};
use crate::state::{
    Phase, Restored, Selection, Stage, VoterStatus, World, generation_bits, group_bit, prepare_bit,
    stop_bit,
};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt::Write as _;
use std::hash::{BuildHasherDefault, Hasher};
use std::rc::Rc;
use strum::{Display, EnumIter, IntoEnumIterator};

const ROOT: u32 = u32::MAX;
const PROGRESS_EVERY: usize = 250_000;
const BOUNDED: u8 = 1;
const FINISHED: u8 = 2;
const VIOLATING: u8 = 4;

/// Situations the scenarios must reach, so a safe result is not vacuous.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Situation {
    /// The source serves again after a committed and archived Abort.
    SourceResumed,
    /// A destination opened and acknowledged its first write.
    DestinationServed,
    /// A second attempt into the reclaimed destination started after Abort.
    RetryReserved,
    /// A second attempt out of the opened destination started after Grant.
    OutboundReserved,
    /// The decision is durable, the only voter that knew it is lost and nobody else knows.
    OnlyObserverLost,
    /// A voter learned the decision in a view where nobody proposed it.
    SurvivorLearnedDecision,
    /// A certificate was archived while a voter is permanently lost.
    ArchivedWithoutLostVoter,
    /// A later owner term replaced the coordinator.
    CoordinatorReplaced,
    /// A seal for a cancelled group is still deliverable.
    LateSealAfterCancellation,
    /// An import is still deliverable to a destination that opened.
    LateImportAfterOpening,
    /// A stop dispatch naming an earlier boot is still deliverable.
    StaleStopInFlight,
    /// A restored source image started and stays isolated.
    RestoredImageIsolated,
    /// A restore on the recorded source disk was permitted after abort.
    RestoredSourceServing,
    /// The source retired while the destination still references the shared object.
    SharedObjectRetained,
    /// The last attempt finished.
    Finished,
}

/// When a search may stop before exhausting its bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Never,
    /// Expands past promise violations, since one can lead to a history violation.
    AtHistoryViolation,
    AtAnyViolation,
}

/// What one search established.
pub struct Report {
    pub name: String,
    pub disabled: Option<Guard>,
    pub generations: u8,
    pub bounds: Bounds,
    pub states: usize,
    pub transitions: usize,
    pub fault_transitions: usize,
    pub depth: usize,
    /// States a limit cut short.
    pub frontier: usize,
    /// Violating states left unexpanded.
    pub pruned: usize,
    pub incomplete: bool,
    pub reached: Vec<(Situation, usize)>,
    pub missing: Vec<(Prerequisite, usize)>,
    pub history_violation: Option<(Violation, Vec<Action>)>,
    pub promise_violation: Option<(Violation, Vec<Action>)>,
    /// The progress passes ran. A search that stopped at its first violation skips them.
    pub liveness: bool,
    pub finished: usize,
    pub dead_ends: usize,
    /// Missing prerequisites of dead ends where no non-fault step is enabled.
    pub dead_end_missing: Vec<(Prerequisite, usize)>,
    /// The shallowest such quiescent dead end, else the shallowest dead end.
    pub dead_end_trace: Option<(Prerequisite, Vec<Action>)>,
    pub bound_only: usize,
    pub bound_only_trace: Option<Vec<Action>>,
    /// States that cannot finish once faults stop, using only non-fault steps.
    pub stuck: usize,
    pub stuck_trace: Option<(Prerequisite, Vec<Action>)>,
    /// Nontrivial strongly connected components of non-fault steps outside success.
    pub cycles: usize,
    /// Such components a weakly fair schedule never has to leave.
    pub fair_traps: usize,
    pub fair_trap_trace: Option<Vec<Action>>,
    pub finish_trace: Option<Vec<Action>>,
}

pub struct Explorer<'a> {
    model: Model<'a>,
    root: World,
    stop: Stop,
}

/// Parent edges retain the first shortest path to each state.
struct Graph {
    worlds: Vec<Rc<World>>,
    parents: Vec<(u32, u32)>,
    depth: Vec<u16>,
    flags: Vec<u8>,
    edges: Vec<u32>,
    faults: Vec<bool>,
    offsets: Vec<usize>,
}

/// Reverse adjacency of one edge subset.
struct Reverse {
    offsets: Vec<usize>,
    sources: Vec<u32>,
}

/// Multiplicative hashing of the small state, much faster than `SipHash` in debug builds.
#[derive(Default)]
struct StateHasher(u64);

type StateMap<K, V> = HashMap<K, V, BuildHasherDefault<StateHasher>>;

impl<'a> Explorer<'a> {
    #[must_use]
    pub fn new(spec: &'a Spec, stop: Stop) -> Self {
        Self::from_root(spec, World::initial(spec), stop)
    }

    /// Explore from `root`, a state a scripted prefix reached.
    #[must_use]
    pub const fn from_root(spec: &'a Spec, root: World, stop: Stop) -> Self {
        assert!(
            spec.bounds.views < 8,
            "view masks hold views zero through seven"
        );
        Self {
            model: Model { spec },
            root,
            stop,
        }
    }

    /// Breadth first, so the first violation found has a shortest trace.
    /// Finished states are expanded too, so late deliveries after the finish are checked.
    #[must_use]
    pub fn run(&self) -> Report {
        let spec = self.model.spec;
        let root = Rc::new(self.root);
        let mut graph = Graph {
            worlds: vec![Rc::clone(&root)],
            parents: vec![(ROOT, 0)],
            depth: vec![0],
            flags: vec![self.classify(&self.root, &mut None, &mut None, 0)],
            edges: Vec::new(),
            faults: Vec::new(),
            offsets: vec![0],
        };
        let mut seen: StateMap<Rc<World>, u32> = StateMap::default();
        seen.insert(Rc::clone(&root), 0);
        let mut queue = VecDeque::from([(0u32, root)]);
        let mut reached: BTreeMap<Situation, usize> = BTreeMap::new();
        let mut missing: BTreeMap<Prerequisite, usize> = BTreeMap::new();
        let mut history_violation: Option<(Violation, u32)> = None;
        let mut promise_violation: Option<(Violation, u32)> = None;
        let mut incomplete = false;
        let mut expanded = 0usize;
        while let Some((current, world)) = queue.pop_front() {
            let current_index = current as usize;
            self.note_situations(&world, current, &mut reached);
            if graph.flags[current_index] & FINISHED == 0 {
                *missing.entry(self.model.missing(&world)).or_default() += 1;
            }
            if graph.flags[current_index] & VIOLATING != 0 {
                graph.offsets.push(graph.edges.len());
                continue;
            }
            if expanded >= spec.bounds.states_max {
                incomplete = true;
                graph.flags[current_index] |= BOUNDED;
                graph.offsets.push(graph.edges.len());
                continue;
            }
            expanded += 1;
            if expanded.is_multiple_of(PROGRESS_EVERY) {
                eprintln!(
                    "{}: expanded {expanded}, known {}, depth {}",
                    spec.name,
                    graph.parents.len(),
                    graph.depth[current_index]
                );
            }
            let expansion = self.model.expand(&world);
            if expansion.bounded {
                graph.flags[current_index] |= BOUNDED;
            }
            for (position, (_, next, fault)) in expansion.successors.into_iter().enumerate() {
                let target = if let Some(&known) = seen.get(&next) {
                    known
                } else {
                    let id = u32::try_from(graph.parents.len()).expect("state index fits");
                    let key = Rc::new(next);
                    seen.insert(Rc::clone(&key), id);
                    let flags =
                        self.classify(&key, &mut history_violation, &mut promise_violation, id);
                    graph.worlds.push(Rc::clone(&key));
                    graph
                        .parents
                        .push((current, u32::try_from(position).expect("fits")));
                    graph.depth.push(graph.depth[current_index] + 1);
                    graph.flags.push(flags);
                    queue.push_back((id, key));
                    id
                };
                graph.edges.push(target);
                graph.faults.push(fault);
            }
            graph.offsets.push(graph.edges.len());
            if self.stopped(history_violation.is_some(), promise_violation.is_some()) {
                incomplete = true;
                break;
            }
        }
        drop(queue);
        drop(seen);
        while graph.offsets.len() < graph.parents.len() + 1 {
            graph.offsets.push(graph.edges.len());
        }
        self.report(
            &graph,
            reached,
            missing,
            history_violation,
            promise_violation,
            incomplete,
        )
    }

    /// Flags of a newly found state, recording its first violations.
    fn classify(
        &self,
        world: &World,
        history_violation: &mut Option<(Violation, u32)>,
        promise_violation: &mut Option<(Violation, u32)>,
        id: u32,
    ) -> u8 {
        let mut flags = 0;
        if self.model.succeeded(world) {
            flags |= FINISHED;
        }
        let found = self.model.violations(world);
        if found.iter().any(|violation| self.halts_at(violation)) {
            flags |= VIOLATING;
        }
        for violation in found {
            if violation.is_history() {
                history_violation.get_or_insert((violation, id));
            } else {
                promise_violation.get_or_insert((violation, id));
            }
        }
        flags
    }

    fn report(
        &self,
        graph: &Graph,
        reached: BTreeMap<Situation, usize>,
        missing: BTreeMap<Prerequisite, usize>,
        history_violation: Option<(Violation, u32)>,
        promise_violation: Option<(Violation, u32)>,
        incomplete: bool,
    ) -> Report {
        let spec = self.model.spec;
        let stopped_early = self.stopped(history_violation.is_some(), promise_violation.is_some());
        let mut report = Report {
            name: spec.name.to_string(),
            disabled: spec.disabled,
            generations: spec.generations,
            bounds: spec.bounds,
            states: graph.parents.len(),
            transitions: graph.edges.len(),
            fault_transitions: graph.faults.iter().filter(|fault| **fault).count(),
            depth: graph.depth.iter().copied().max().unwrap_or(0).into(),
            frontier: graph
                .flags
                .iter()
                .filter(|flags| **flags & BOUNDED != 0)
                .count(),
            pruned: graph
                .flags
                .iter()
                .filter(|flags| **flags & VIOLATING != 0)
                .count(),
            incomplete,
            reached: reached.into_iter().collect(),
            missing: missing.into_iter().collect(),
            history_violation: history_violation
                .map(|(violation, id)| (violation, self.replay(graph, id))),
            promise_violation: promise_violation
                .map(|(violation, id)| (violation, self.replay(graph, id))),
            liveness: !stopped_early,
            finished: 0,
            dead_ends: 0,
            dead_end_missing: Vec::new(),
            dead_end_trace: None,
            bound_only: 0,
            bound_only_trace: None,
            stuck: 0,
            stuck_trace: None,
            cycles: 0,
            fair_traps: 0,
            fair_trap_trace: None,
            finish_trace: None,
        };
        if report.liveness {
            self.liveness(graph, &mut report);
        }
        report
    }

    const fn stopped(&self, history: bool, promise: bool) -> bool {
        match self.stop {
            Stop::Never => false,
            Stop::AtHistoryViolation => history,
            Stop::AtAnyViolation => history || promise,
        }
    }

    /// Whether a state with `violation` stays unexpanded.
    const fn halts_at(&self, violation: &Violation) -> bool {
        violation.is_history() || !matches!(self.stop, Stop::AtHistoryViolation)
    }

    /// Actions from the root to `state`, by re-expanding along the parents.
    fn replay(&self, graph: &Graph, state: u32) -> Vec<Action> {
        self.replay_positions(&positions_to(graph, state)).0
    }

    fn replay_positions(&self, positions: &[u32]) -> (Vec<Action>, World) {
        let mut world = self.root;
        let mut actions = Vec::with_capacity(positions.len());
        for position in positions {
            let (action, next, _) = self
                .model
                .expand(&world)
                .successors
                .into_iter()
                .nth(*position as usize)
                .expect("replay follows a recorded successor");
            actions.push(action);
            world = next;
        }
        (actions, world)
    }

    fn note_situations(&self, world: &World, state: u32, reached: &mut BTreeMap<Situation, usize>) {
        for situation in Situation::iter() {
            if !reached.contains_key(&situation) && self.situation_holds(world, situation) {
                reached.insert(situation, state as usize);
            }
        }
    }

    fn situation_holds(&self, world: &World, situation: Situation) -> bool {
        let voters = &world.metadata.voters;
        let slot = world.slot();
        match situation {
            Situation::SourceResumed => {
                world.record.selection == Selection::Source
                    && (0..GROUPS)
                        .all(|group| world.group(world.source(), group).phase == Phase::Serving)
            }
            Situation::DestinationServed => world.ledger.acknowledged[slot]
                .is_some_and(|deployment| deployment == world.destination()),
            Situation::RetryReserved => {
                world.generation == 2 && world.source() == world.ledger.sources[0]
            }
            Situation::OutboundReserved => {
                world.generation == 2 && world.source() == world.ledger.destinations[0]
            }
            Situation::OnlyObserverLost => {
                world.ledger.committed[slot].is_some()
                    && voters
                        .iter()
                        .any(|voter| voter.status == VoterStatus::Lost && voter.commit_known)
                    && !voters.iter().any(|voter| {
                        voter.status != VoterStatus::Lost
                            && (voter.commit_known || voter.applied.is_some())
                    })
            }
            Situation::SurvivorLearnedDecision => voters.iter().any(|voter| {
                voter.status == VoterStatus::Up
                    && voter.commit_known
                    && voter.entry.is_some_and(|decision| {
                        world.metadata.prepares & prepare_bit(voter.view, decision) == 0
                    })
            }),
            Situation::ArchivedWithoutLostVoter => {
                world.coordinator.archive.is_some()
                    && voters.iter().any(|voter| voter.status == VoterStatus::Lost)
            }
            Situation::CoordinatorReplaced => world.coordinator.term > 0,
            Situation::LateSealAfterCancellation => (1..=world.generation).any(|generation| {
                (0..GROUPS).any(|group| {
                    world.network.seals & group_bit(generation, group) != 0
                        && world.ledger.cancelled[usize::from(generation - 1)][group]
                })
            }),
            Situation::LateImportAfterOpening => (1..=world.generation).any(|generation| {
                let destination = world.ledger.destinations[usize::from(generation - 1)];
                world.target(destination).stage == Stage::Opened
                    && world.target(destination).generation == generation
                    && world.network.imports & generation_bits(generation) != 0
            }),
            Situation::StaleStopInFlight => (0..world.process.boot).any(|boot| {
                (0..=world.coordinator.term)
                    .any(|term| world.network.stops & stop_bit(term, boot) != 0)
            }),
            Situation::RestoredImageIsolated => world.restored == Restored::Isolated,
            Situation::RestoredSourceServing => {
                world.restored == Restored::Source
                    && world.record.selection == Selection::Source
                    && (0..GROUPS)
                        .all(|group| world.group(world.source(), group).phase == Phase::Serving)
            }
            Situation::SharedObjectRetained => {
                world.object.present
                    && !world.object.source_reference
                    && world.object.destination_reference
            }
            Situation::Finished => self.model.succeeded(world),
        }
    }

    /// Backward reachability to success over all steps is the first screen.
    /// Then faults stop: every state must still finish through non-fault
    /// steps, and no cycle of non-fault steps may hold a weakly fair schedule.
    fn liveness(&self, graph: &Graph, report: &mut Report) {
        let count = graph.parents.len();
        let all = reverse(graph, |_| true);
        let fault_free = reverse(graph, |edge| !graph.faults[edge]);
        let can_finish = reaches(graph, &all, FINISHED);
        let can_finish_or_bound = reaches(graph, &all, FINISHED | BOUNDED);
        let fault_free_finish = reaches(graph, &fault_free, FINISHED | BOUNDED);
        report.finished = graph
            .flags
            .iter()
            .filter(|flags| **flags & FINISHED != 0)
            .count();
        let quiescent = |state: usize| {
            (graph.offsets[state]..graph.offsets[state + 1]).all(|edge| graph.faults[edge])
        };
        let shallower = |state: usize, best: Option<usize>| {
            best.is_none_or(|best| graph.depth[state] < graph.depth[best])
        };
        let mut shallowest_dead: Option<usize> = None;
        let mut shallowest_quiet_dead: Option<usize> = None;
        let mut shallowest_bound_only: Option<usize> = None;
        let mut shallowest_stuck: Option<usize> = None;
        let mut shallowest_quiet_stuck: Option<usize> = None;
        let mut dead_end_missing: BTreeMap<Prerequisite, usize> = BTreeMap::new();
        for state in 0..count {
            if graph.flags[state] & VIOLATING != 0 {
                continue;
            }
            if !fault_free_finish[state] {
                report.stuck += 1;
                if shallower(state, shallowest_stuck) {
                    shallowest_stuck = Some(state);
                }
                if quiescent(state) && shallower(state, shallowest_quiet_stuck) {
                    shallowest_quiet_stuck = Some(state);
                }
            }
            if can_finish[state] {
                continue;
            }
            if can_finish_or_bound[state] {
                report.bound_only += 1;
                if shallower(state, shallowest_bound_only) {
                    shallowest_bound_only = Some(state);
                }
                continue;
            }
            report.dead_ends += 1;
            if shallower(state, shallowest_dead) {
                shallowest_dead = Some(state);
            }
            if quiescent(state) {
                *dead_end_missing
                    .entry(self.model.missing(&graph.worlds[state]))
                    .or_default() += 1;
                if shallower(state, shallowest_quiet_dead) {
                    shallowest_quiet_dead = Some(state);
                }
            }
        }
        let classified = |state: usize| {
            let id = u32::try_from(state).expect("state index fits");
            (
                self.model.missing(&graph.worlds[state]),
                self.replay(graph, id),
            )
        };
        report.dead_end_missing = dead_end_missing.into_iter().collect();
        report.dead_end_trace = shallowest_quiet_dead.or(shallowest_dead).map(classified);
        report.stuck_trace = shallowest_quiet_stuck.or(shallowest_stuck).map(classified);
        report.bound_only_trace = shallowest_bound_only
            .map(|state| self.replay(graph, u32::try_from(state).expect("state index fits")));
        self.fairness(graph, report);
        report.finish_trace = self.finish_from(graph, 0);
    }

    /// Tarjan over non-fault steps between states that are neither finished
    /// nor violating. A component is a fair trap when every action enabled
    /// throughout it also has a step that stays inside it.
    fn fairness(&self, graph: &Graph, report: &mut Report) {
        let eligible = |state: usize| graph.flags[state] & (FINISHED | VIOLATING) == 0;
        let components = strongly_connected(graph, eligible);
        for component in &components {
            report.cycles += 1;
            let members: BTreeSet<u32> = component.iter().copied().collect();
            let mut always: Option<BTreeSet<Action>> = None;
            let mut staying: BTreeSet<Action> = BTreeSet::new();
            for &state in component {
                let world = &graph.worlds[state as usize];
                let first_edge = graph.offsets[state as usize];
                let mut enabled: BTreeSet<Action> = BTreeSet::new();
                for (position, (action, _, fault)) in
                    self.model.expand(world).successors.into_iter().enumerate()
                {
                    if fault {
                        continue;
                    }
                    if members.contains(&graph.edges[first_edge + position]) {
                        staying.insert(action);
                    }
                    enabled.insert(action);
                }
                always = Some(match always {
                    None => enabled,
                    Some(previous) => previous.intersection(&enabled).copied().collect(),
                });
            }
            if always.unwrap_or_default().is_subset(&staying) {
                report.fair_traps += 1;
                if report.fair_trap_trace.is_none() {
                    report.fair_trap_trace = Some(self.replay(graph, component[0]));
                }
            }
        }
    }

    /// The shortest finish from `start` inside the explored graph.
    fn finish_from(&self, graph: &Graph, start: usize) -> Option<Vec<Action>> {
        let mut parent: HashMap<usize, (usize, u32)> = HashMap::new();
        let mut queue = VecDeque::from([start]);
        parent.insert(start, (start, 0));
        let mut end = None;
        while let Some(state) = queue.pop_front() {
            if graph.flags[state] & FINISHED != 0 {
                end = Some(state);
                break;
            }
            let edges = &graph.edges[graph.offsets[state]..graph.offsets[state + 1]];
            for (position, &next) in edges.iter().enumerate() {
                if let Entry::Vacant(slot) = parent.entry(next as usize) {
                    slot.insert((state, u32::try_from(position).expect("fits")));
                    queue.push_back(next as usize);
                }
            }
        }
        let mut suffix = Vec::new();
        let mut state = end?;
        while state != start {
            let (previous, position) = parent[&state];
            suffix.push(position);
            state = previous;
        }
        suffix.reverse();
        let mut positions = positions_to(graph, u32::try_from(start).expect("fits"));
        positions.extend(suffix);
        Some(self.replay_positions(&positions).0)
    }
}

impl Hasher for StateHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.add(u64::from(*byte));
        }
    }

    fn write_u8(&mut self, value: u8) {
        self.add(u64::from(value));
    }

    fn write_u16(&mut self, value: u16) {
        self.add(u64::from(value));
    }

    fn write_u32(&mut self, value: u32) {
        self.add(u64::from(value));
    }

    fn write_u64(&mut self, value: u64) {
        self.add(value);
    }

    fn write_usize(&mut self, value: usize) {
        self.add(value as u64);
    }

    fn write_isize(&mut self, value: isize) {
        self.add(value.cast_unsigned() as u64);
    }
}

impl StateHasher {
    const fn add(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95);
    }
}

impl Report {
    /// Human-readable summary for the test log and the review record.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::new();
        let bounds = &self.bounds;
        let _ = writeln!(
            out,
            "scenario {} over {} attempts",
            self.name, self.generations
        );
        if let Some(guard) = self.disabled {
            let _ = writeln!(out, "  guard {guard} disabled");
        }
        let _ = writeln!(
            out,
            "  network is a set, late, duplicate and missing deliveries are unbounded"
        );
        let _ = writeln!(
            out,
            "  views {} voter crashes {} voter losses {} suspicions {} coordinator crashes {} group restarts {} target crashes {} restores {} expanded state cap {}",
            bounds.views,
            bounds.voter_crashes,
            bounds.voter_losses,
            bounds.suspicions,
            bounds.coordinator_crashes,
            bounds.group_restarts,
            bounds.target_crashes,
            bounds.restores,
            bounds.states_max
        );
        let _ = writeln!(
            out,
            "  states {} transitions {} fault transitions {} depth {} frontier {} pruned {} incomplete {}",
            self.states,
            self.transitions,
            self.fault_transitions,
            self.depth,
            self.frontier,
            self.pruned,
            self.incomplete
        );
        if self.liveness {
            let _ = writeln!(
                out,
                "  finished {} dead_ends {} bound_only {} stuck_after_faults {} non_fault_cycles {} fair_traps {}",
                self.finished,
                self.dead_ends,
                self.bound_only,
                self.stuck,
                self.cycles,
                self.fair_traps
            );
        } else {
            let _ = writeln!(
                out,
                "  liveness not checked, the search stopped at its first violation"
            );
        }
        for (situation, state) in &self.reached {
            let _ = writeln!(out, "  reached {situation} first at state {state}");
        }
        let _ = write!(out, "  missing prerequisites of nonterminal states:");
        for (prerequisite, states) in &self.missing {
            let _ = write!(out, " {prerequisite} {states}");
        }
        let _ = writeln!(out);
        self.render_traces(&mut out);
        out
    }

    #[must_use]
    pub fn reached(&self, situation: Situation) -> bool {
        self.reached
            .iter()
            .any(|(reached, _)| *reached == situation)
    }

    fn render_traces(&self, out: &mut String) {
        if let Some((violation, trace)) = &self.history_violation {
            let _ = writeln!(
                out,
                "  history violation: {violation} after {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
        if let Some((violation, trace)) = &self.promise_violation {
            let _ = writeln!(
                out,
                "  promise violation: {violation} after {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
        if !self.dead_end_missing.is_empty() {
            let _ = write!(out, "  missing prerequisites of quiescent dead ends:");
            for (prerequisite, states) in &self.dead_end_missing {
                let _ = write!(out, " {prerequisite} {states}");
            }
            let _ = writeln!(out);
        }
        if let Some((missing, trace)) = &self.dead_end_trace {
            let _ = writeln!(
                out,
                "  dead end missing {missing} after {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
        if let Some((missing, trace)) = &self.stuck_trace {
            let _ = writeln!(
                out,
                "  stuck once faults stop, missing {missing}, after {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
        if let Some(trace) = &self.bound_only_trace {
            let _ = writeln!(
                out,
                "  progress only past a bound after {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
        if let Some(trace) = &self.fair_trap_trace {
            let _ = writeln!(out, "  fair trap entered after {} steps", trace.len());
            render_trace(out, trace);
        }
        if let Some(trace) = &self.finish_trace {
            let _ = writeln!(out, "  shortest finish, {} steps", trace.len());
            render_trace(out, trace);
        }
    }
}

/// Prints a scripted prefix so a trace from a scripted root reads in full.
pub fn render_trace_to_stdout(trace: &[Action]) {
    let mut out = String::new();
    render_trace(&mut out, trace);
    print!("{out}");
}

pub fn render_trace(out: &mut String, trace: &[Action]) {
    for (step, action) in trace.iter().enumerate() {
        let _ = writeln!(out, "    {:>3}. {action}", step + 1);
    }
}

fn positions_to(graph: &Graph, state: u32) -> Vec<u32> {
    let mut path = Vec::new();
    let mut current = state;
    while current != 0 && current != ROOT {
        path.push(graph.parents[current as usize].1);
        current = graph.parents[current as usize].0;
    }
    path.reverse();
    path
}

fn reverse(graph: &Graph, keep: impl Fn(usize) -> bool) -> Reverse {
    let count = graph.parents.len();
    let mut offsets = vec![0usize; count + 1];
    for (edge, &target) in graph.edges.iter().enumerate() {
        if keep(edge) {
            offsets[target as usize + 1] += 1;
        }
    }
    for state in 0..count {
        offsets[state + 1] += offsets[state];
    }
    let mut fill = offsets.clone();
    let mut sources = vec![0u32; offsets[count]];
    for state in 0..count {
        for edge in graph.offsets[state]..graph.offsets[state + 1] {
            if keep(edge) {
                let slot = &mut fill[graph.edges[edge] as usize];
                sources[*slot] = u32::try_from(state).expect("state index fits");
                *slot += 1;
            }
        }
    }
    Reverse { offsets, sources }
}

/// States with a path through `reverse` to a state carrying any of `seed`.
fn reaches(graph: &Graph, reverse: &Reverse, seed: u8) -> Vec<bool> {
    let count = graph.parents.len();
    let mut marked = vec![false; count];
    let mut stack: Vec<usize> = (0..count)
        .filter(|state| graph.flags[*state] & seed != 0)
        .collect();
    for state in &stack {
        marked[*state] = true;
    }
    while let Some(state) = stack.pop() {
        for &source in &reverse.sources[reverse.offsets[state]..reverse.offsets[state + 1]] {
            if !marked[source as usize] {
                marked[source as usize] = true;
                stack.push(source as usize);
            }
        }
    }
    marked
}

/// Iterative Tarjan over non-fault edges between eligible states.
fn strongly_connected(graph: &Graph, eligible: impl Fn(usize) -> bool) -> Vec<Vec<u32>> {
    const UNVISITED: u32 = u32::MAX;
    let count = graph.parents.len();
    let mut index = vec![UNVISITED; count];
    let mut low = vec![0u32; count];
    let mut on_stack = vec![false; count];
    let mut stack: Vec<u32> = Vec::new();
    let mut components = Vec::new();
    let mut next_index = 0u32;
    let successors = |state: usize| graph.offsets[state]..graph.offsets[state + 1];
    for start in 0..count {
        if index[start] != UNVISITED || !eligible(start) {
            continue;
        }
        let mut frames = vec![(start, successors(start))];
        index[start] = next_index;
        low[start] = next_index;
        next_index += 1;
        stack.push(u32::try_from(start).expect("state index fits"));
        on_stack[start] = true;
        while let Some((state, children)) = frames.last_mut() {
            if let Some(edge) = children.next() {
                let child = graph.edges[edge] as usize;
                if graph.faults[edge] || !eligible(child) {
                    continue;
                }
                if index[child] == UNVISITED {
                    index[child] = next_index;
                    low[child] = next_index;
                    next_index += 1;
                    stack.push(u32::try_from(child).expect("state index fits"));
                    on_stack[child] = true;
                    let grandchildren = successors(child);
                    frames.push((child, grandchildren));
                } else if on_stack[child] {
                    low[*state] = low[*state].min(index[child]);
                }
                continue;
            }
            let state = *state;
            frames.pop();
            if let Some((parent, _)) = frames.last() {
                low[*parent] = low[*parent].min(low[state]);
            }
            if low[state] == index[state] {
                if stack.last().is_some_and(|member| *member as usize == state) {
                    stack.pop();
                    on_stack[state] = false;
                    continue;
                }
                let mut component = Vec::new();
                while let Some(member) = stack.pop() {
                    on_stack[member as usize] = false;
                    component.push(member);
                    if member as usize == state {
                        break;
                    }
                }
                components.push(component);
            }
        }
    }
    components
}
