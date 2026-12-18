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

use crate::actions::{Action, MergeTally, Model};
use crate::headers::{HeaderTable, Kind};
use crate::invariants::Violation;
use crate::spec::{Bounds, Guard, SOURCE, Spec, StorageFault, TARGET, UserDurability};
use crate::state::{Budget, Coordinator, History, Message, Node, Status, World};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt::Write as _;
use std::hash::Hash;
use std::rc::Rc;
use std::time::{Duration, Instant};
use strum::{Display, EnumIter, IntoEnumIterator};

const ROOT: u32 = u32::MAX;
const PROGRESS_EVERY: usize = 250_000;
const BOUNDED: u8 = 1;
const FINISHED: u8 = 2;
const VIOLATING: u8 = 4;

/// Situations the reference scenarios must reach, so a safe result is not
/// vacuous.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Display, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum Situation {
    /// The cut committed and the source primary went down before any target heard of it.
    SourcePrimaryLostBeforeNotice,
    /// The source group elected again after the cut committed.
    SourceRecoveredCut,
    /// A target holds the cut's headers while a body it needs is still missing.
    BodyWithheld,
    /// The designated target primary went down after entry, before the confirmation.
    TargetPrimaryLostBeforeConfirm,
    /// The designated target primary went down after the confirmation committed.
    TargetPrimaryLostAfterConfirm,
    /// A later target view started without the designated primary.
    TargetElectedAgain,
    /// The source committed abandonment and a subsequent user write.
    SourceReopened,
    /// The source committed a cut despite a cancellation request.
    CutWonCancellation,
    /// The confirmation committed.
    Confirmed,
    /// A source-only copy retired.
    SourceRetired,
    /// The whole move finished.
    Finished,
}

/// What one search established.
pub struct Report {
    pub name: String,
    pub initial: String,
    pub source_order: Vec<u8>,
    pub target_order: Vec<u8>,
    pub target_primary: u8,
    pub user_durability: UserDurability,
    pub storage_fault: StorageFault,
    pub split_writes: bool,
    pub disabled_guard: Option<Guard>,
    pub bounds: Bounds,
    pub log_depth: u64,
    pub identities: usize,
    pub expansions: usize,
    pub states: usize,
    pub transitions: usize,
    pub depth: usize,
    pub frontier: usize,
    pub incomplete: bool,
    pub wall_time: Duration,
    pub peak_memory_kib: Option<u64>,
    pub merges: MergeTally,
    pub reached: Vec<(Situation, usize)>,
    pub history_violation: Option<(Violation, Vec<Action>)>,
    pub promise_violation: Option<(Violation, Vec<Action>)>,
    /// The liveness pass ran. A search that stopped at its first violation skips it.
    pub liveness: bool,
    pub finished: usize,
    pub dead_ends: usize,
    pub dead_end_trace: Option<Vec<Action>>,
    pub bound_only: usize,
    pub bound_only_trace: Option<Vec<Action>>,
    pub recovery_trace: Option<Vec<Action>>,
    pub finish_trace: Option<Vec<Action>>,
}

/// When a search may stop before exhausting its bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Never,
    /// Expands past promise violations, since one can lead to a history violation.
    AtHistoryViolation,
    AtAnyViolation,
}

pub struct Explorer<'a> {
    model: Model<'a>,
    root: World,
    stop: Stop,
}

/// Parent edges retain the first shortest path to each state.
struct Graph {
    parents: Vec<(u32, u32)>,
    depth: Vec<u16>,
    flags: Vec<u8>,
    edges: Vec<u32>,
    offsets: Vec<usize>,
}

#[derive(Default)]
struct Violations {
    history: Option<(Violation, u32)>,
    promise: Option<(Violation, u32)>,
}

impl<'a> Explorer<'a> {
    #[must_use]
    pub fn new(spec: &'a Spec, table: &'a HeaderTable, stop: Stop) -> Self {
        Self::from_root(spec, table, World::initial(spec), stop)
    }

    /// Explore from `root`, a state a scripted prefix reached.
    #[must_use]
    pub const fn from_root(
        spec: &'a Spec,
        table: &'a HeaderTable,
        root: World,
        stop: Stop,
    ) -> Self {
        Self {
            model: Model { spec, table },
            root,
            stop,
        }
    }

    /// Breadth first, so the first violation found has a shortest trace.
    #[must_use]
    pub fn run(&self) -> Report {
        let started = Instant::now();
        let spec = self.model.spec;
        let mut components = StateComponents::new();
        let root = Rc::new(components.key(&self.root));
        let mut graph = Graph {
            parents: vec![(ROOT, 0)],
            depth: vec![0],
            flags: vec![0],
            edges: Vec::new(),
            offsets: vec![0],
        };
        let mut seen = HashMap::from([(Rc::clone(&root), 0u32)]);
        let mut queue = VecDeque::from([(0u32, root)]);
        let mut merges = MergeTally::default();
        let mut reached: HashMap<Situation, usize> = HashMap::new();
        let mut violations = Violations::default();
        let mut incomplete = false;
        let mut expanded = 0usize;
        while let Some((current, key)) = queue.pop_front() {
            let world = components.world(&key);
            let current_index = current as usize;
            self.note_situations(&world, current, &mut reached);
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
            if graph.flags[current_index] & (FINISHED | VIOLATING) != 0 {
                graph.offsets.push(graph.edges.len());
                continue;
            }
            let expansion = self.model.expand(&world);
            merges.add(expansion.merges);
            if expansion.bounded {
                graph.flags[current_index] |= BOUNDED;
            }
            for (position, (_, next)) in expansion.successors.into_iter().enumerate() {
                let key = components.key(&next);
                let target = if let Some(existing) = seen.get(&key) {
                    *existing
                } else {
                    let id = u32::try_from(graph.parents.len()).expect("state index fits");
                    let key = Rc::new(key);
                    seen.insert(Rc::clone(&key), id);
                    let flags = self.observe(&next, id, &mut violations);
                    graph
                        .parents
                        .push((current, u32::try_from(position).expect("fits")));
                    graph.depth.push(graph.depth[current_index] + 1);
                    graph.flags.push(flags);
                    queue.push_back((id, key));
                    id
                };
                graph.edges.push(target);
            }
            graph.offsets.push(graph.edges.len());
            if self.stopped(violations.history.is_some(), violations.promise.is_some()) {
                incomplete = true;
                break;
            }
        }
        drop(queue);
        drop(seen);
        drop(components);
        while graph.offsets.len() < graph.parents.len() + 1 {
            graph.offsets.push(graph.edges.len());
        }
        let mut report = self.report(&graph, expanded, merges, reached, violations, incomplete);
        report.wall_time = started.elapsed();
        report.peak_memory_kib = peak_memory_kib();
        report
    }

    fn observe(&self, next: &World, id: u32, violations: &mut Violations) -> u8 {
        let mut flags = if self.model.succeeded(next) {
            FINISHED
        } else {
            0
        };
        for violation in self.model.violations(next) {
            if self.halts_at(&violation) {
                flags |= VIOLATING;
            }
            if violation.is_history() {
                violations.history.get_or_insert((violation, id));
            } else {
                violations.promise.get_or_insert((violation, id));
            }
        }
        flags
    }

    fn report(
        &self,
        graph: &Graph,
        expansions: usize,
        merges: MergeTally,
        reached: HashMap<Situation, usize>,
        violations: Violations,
        incomplete: bool,
    ) -> Report {
        let spec = self.model.spec;
        let mut situations: Vec<(Situation, usize)> = reached.into_iter().collect();
        situations.sort_by_key(|(situation, _)| *situation as u8);
        let stopped_early =
            self.stopped(violations.history.is_some(), violations.promise.is_some());
        let mut report = Report {
            name: spec.name.to_string(),
            initial: if self.root == World::initial(spec) {
                format!(
                    "fresh source {:?}, target {:?}, target primary {}",
                    spec.source.nodes(),
                    spec.target.nodes(),
                    spec.target_primary
                )
            } else {
                format!(
                    "source {:?}, target {:?}, target primary {}, scripted root {:?}",
                    spec.source.nodes(),
                    spec.target.nodes(),
                    spec.target_primary,
                    self.root
                )
            },
            source_order: spec.source.nodes().to_vec(),
            target_order: spec.target.nodes().to_vec(),
            target_primary: spec.target_primary,
            user_durability: spec.user_durability,
            storage_fault: spec.storage_fault,
            split_writes: spec.split_writes,
            disabled_guard: spec.disabled,
            bounds: spec.bounds,
            log_depth: spec.op_max(),
            identities: spec.union_size(),
            expansions,
            states: graph.parents.len(),
            transitions: graph.edges.len(),
            depth: graph.depth.iter().copied().max().unwrap_or(0) as usize,
            frontier: graph
                .flags
                .iter()
                .filter(|flags| **flags & BOUNDED != 0)
                .count(),
            incomplete,
            wall_time: Duration::ZERO,
            peak_memory_kib: None,
            merges,
            reached: situations,
            history_violation: violations
                .history
                .map(|(violation, id)| (violation, self.replay(graph, id))),
            promise_violation: violations
                .promise
                .map(|(violation, id)| (violation, self.replay(graph, id))),
            liveness: !stopped_early,
            finished: 0,
            dead_ends: 0,
            dead_end_trace: None,
            bound_only: 0,
            bound_only_trace: None,
            recovery_trace: None,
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
        self.replay_positions(&positions_to(graph, state))
    }

    fn replay_positions(&self, positions: &[u32]) -> Vec<Action> {
        let mut world = self.root.clone();
        let mut actions = Vec::with_capacity(positions.len());
        for position in positions {
            let (action, next) = self
                .model
                .expand(&world)
                .successors
                .into_iter()
                .nth(*position as usize)
                .expect("replay follows a recorded successor");
            actions.push(action);
            world = next;
        }
        actions
    }

    fn note_situations(&self, world: &World, state: u32, reached: &mut HashMap<Situation, usize>) {
        for situation in Situation::iter() {
            if !reached.contains_key(&situation) && self.situation_holds(world, situation) {
                reached.insert(situation, state as usize);
            }
        }
    }

    /// The cut is durable on a source write quorum, so it committed in the
    /// protocol's sense even if no primary announced it.
    fn cut_replicated(&self, world: &World) -> bool {
        let spec = self.model.spec;
        let op_cut = spec.op_cut();
        let holders = world
            .nodes
            .iter()
            .enumerate()
            .filter(|(index, node)| {
                let id = u8::try_from(*index).expect("node fits");
                spec.is_source(id)
                    && node.disk.entry(op_cut).is_some_and(|(header, body)| {
                        body && self.model.table.kind(header) == Kind::Handover
                    })
            })
            .count();
        holders >= spec.write_quorum(SOURCE)
    }

    fn committed_kind(&self, world: &World, op: u64) -> Option<Kind> {
        world.history.committed[usize::try_from(op - 1).expect("fits")]
            .map(|header| self.model.table.kind(header))
    }

    fn situation_holds(&self, world: &World, situation: Situation) -> bool {
        let spec = self.model.spec;
        let source_primary = spec.primary(SOURCE, 0);
        let target_primary = spec.target_primary;
        let confirmed = self.committed_kind(world, spec.op_confirm()) == Some(Kind::Confirm);
        let entered = world
            .nodes
            .iter()
            .any(|node| node.disk.epoch == Some(TARGET));
        match situation {
            Situation::SourcePrimaryLostBeforeNotice => {
                self.cut_replicated(world)
                    && !world.node(source_primary).up
                    && !world
                        .network
                        .iter()
                        .any(|message| matches!(message, Message::Install { .. }))
            }
            Situation::SourceRecoveredCut => world.nodes.iter().any(|node| {
                node.up
                    && node.memory.epoch == Some(SOURCE)
                    && node.memory.status == Status::Normal
                    && node.memory.view > 0
                    && node.memory.cut_committed
            }),
            Situation::BodyWithheld => world.nodes.iter().enumerate().any(|(index, node)| {
                let id = u8::try_from(index).expect("node fits");
                spec.is_target(id)
                    && !spec.is_source(id)
                    && node.up
                    && node.memory.cut_committed
                    && node.memory.epoch.is_none()
                    && node.memory.log.iter().flatten().any(|entry| !entry.body)
            }),
            Situation::TargetPrimaryLostBeforeConfirm => {
                entered && !confirmed && !world.node(target_primary).up
            }
            Situation::TargetPrimaryLostAfterConfirm => confirmed && !world.node(target_primary).up,
            Situation::TargetElectedAgain => world.nodes.iter().any(|node| {
                node.up
                    && node.memory.epoch == Some(TARGET)
                    && node.memory.status == Status::Normal
                    && node.memory.view > spec.start_view(TARGET)
            }),
            Situation::SourceReopened => {
                world.coordinator.cancelled
                    && self.committed_kind(world, spec.op_cut()) == Some(Kind::Abandon)
                    && self.model.succeeded(world)
            }
            Situation::CutWonCancellation => world.coordinator.cancelled && confirmed,
            Situation::Confirmed => confirmed,
            Situation::SourceRetired => world.nodes.iter().any(|node| node.retired),
            Situation::Finished => self.model.succeeded(world),
        }
    }

    /// Every reachable state must still be able to finish, or reach a state a
    /// bound cut short. Anything else is a dead end. A state that can reach
    /// only a bound counts as `bound_only`: its progress is unproven.
    fn liveness(&self, graph: &Graph, report: &mut Report) {
        let count = graph.parents.len();
        let mut reverse_offsets = vec![0usize; count + 1];
        for &target in &graph.edges {
            reverse_offsets[target as usize + 1] += 1;
        }
        for state in 0..count {
            reverse_offsets[state + 1] += reverse_offsets[state];
        }
        let mut fill = reverse_offsets.clone();
        let mut reverse = vec![0u32; graph.edges.len()];
        for state in 0..count {
            for &target in &graph.edges[graph.offsets[state]..graph.offsets[state + 1]] {
                let slot = &mut fill[target as usize];
                reverse[*slot] = u32::try_from(state).expect("state index fits");
                *slot += 1;
            }
        }
        let reaches = |seed: u8| {
            let mut marked = vec![false; count];
            let mut stack: Vec<usize> = (0..count)
                .filter(|state| graph.flags[*state] & seed != 0)
                .collect();
            for state in &stack {
                marked[*state] = true;
            }
            while let Some(state) = stack.pop() {
                for &source in &reverse[reverse_offsets[state]..reverse_offsets[state + 1]] {
                    if !marked[source as usize] {
                        marked[source as usize] = true;
                        stack.push(source as usize);
                    }
                }
            }
            marked
        };
        let can_finish = reaches(FINISHED);
        let can_finish_or_bound = reaches(FINISHED | BOUNDED);
        report.finished = graph
            .flags
            .iter()
            .filter(|flags| **flags & FINISHED != 0)
            .count();
        let mut shallowest: Option<usize> = None;
        let mut shallowest_bound_only: Option<usize> = None;
        let shallower = |state: usize, best: Option<usize>| {
            best.is_none_or(|best| graph.depth[state] < graph.depth[best])
        };
        for state in 0..count {
            if graph.flags[state] & VIOLATING != 0 || can_finish[state] {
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
            if shallower(state, shallowest) {
                shallowest = Some(state);
            }
        }
        let trace =
            |state: usize| self.replay(graph, u32::try_from(state).expect("state index fits"));
        report.dead_end_trace = shallowest.map(trace);
        report.bound_only_trace = shallowest_bound_only.map(trace);
        let start = report
            .reached
            .iter()
            .find(|(situation, _)| *situation == Situation::SourcePrimaryLostBeforeNotice)
            .map(|(_, start)| *start);
        report.recovery_trace = start.and_then(|start| self.finish_from(graph, start));
        report.finish_trace = self.finish_from(graph, 0);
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
                let next = next as usize;
                if let std::collections::hash_map::Entry::Vacant(slot) = parent.entry(next) {
                    slot.insert((state, u32::try_from(position).expect("fits")));
                    queue.push_back(next);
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
        Some(self.replay_positions(&positions))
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

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct StateKey {
    nodes: Box<[u32]>,
    network: u32,
    history: u32,
    coordinator: Coordinator,
    budget: Budget,
}

struct Interned<T> {
    indices: HashMap<Rc<T>, u32>,
    values: Vec<Rc<T>>,
}

impl<T: Clone + Eq + Hash> Interned<T> {
    fn new() -> Self {
        Self {
            indices: HashMap::new(),
            values: Vec::new(),
        }
    }

    fn intern(&mut self, value: &T) -> u32 {
        if let Some(index) = self.indices.get(value) {
            return *index;
        }
        let index = u32::try_from(self.values.len()).expect("state component index fits");
        let value = Rc::new(value.clone());
        self.values.push(Rc::clone(&value));
        self.indices.insert(value, index);
        index
    }

    fn value(&self, index: u32) -> T {
        self.values[index as usize].as_ref().clone()
    }
}

struct StateComponents {
    nodes: Interned<Node>,
    networks: Interned<BTreeSet<Message>>,
    histories: Interned<History>,
}

impl StateComponents {
    fn new() -> Self {
        Self {
            nodes: Interned::new(),
            networks: Interned::new(),
            histories: Interned::new(),
        }
    }

    fn key(&mut self, world: &World) -> StateKey {
        StateKey {
            nodes: world
                .nodes
                .iter()
                .map(|node| self.nodes.intern(node))
                .collect(),
            network: self.networks.intern(&world.network),
            history: self.histories.intern(&world.history),
            coordinator: world.coordinator.clone(),
            budget: world.budget.clone(),
        }
    }

    fn world(&self, key: &StateKey) -> World {
        World {
            nodes: key.nodes.iter().map(|id| self.nodes.value(*id)).collect(),
            network: self.networks.value(key.network),
            history: self.histories.value(key.history),
            coordinator: key.coordinator.clone(),
            budget: key.budget.clone(),
        }
    }
}

impl Report {
    /// Human-readable summary for the test log and the review record.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "scenario {} over {} identities",
            self.name, self.identities
        );
        let _ = writeln!(out, "  initial {}", self.initial);
        let _ = writeln!(
            out,
            "  members source {:?} target {:?} target_primary {}",
            self.source_order, self.target_order, self.target_primary
        );
        let _ = writeln!(
            out,
            "  storage durability {} fault {:?} split_writes {} guards {}",
            self.user_durability,
            self.storage_fault,
            self.split_writes,
            self.disabled_guard.map_or_else(
                || "all_enabled".to_owned(),
                |disabled| format!("all_except_{disabled}")
            )
        );
        let _ = writeln!(
            out,
            "  network is a set, queue length, duplicate deliveries and retries are unbounded"
        );
        let _ = writeln!(
            out,
            "  log depth {} view changes per configuration {} crashes {} storage losses {} expanded state cap {}",
            self.log_depth,
            self.bounds.view_changes,
            self.bounds.crashes,
            self.bounds.storage_losses,
            self.bounds.states_max
        );
        let _ = writeln!(
            out,
            "  expansions {} states {} transitions {} depth {} frontier {} incomplete {} wall_ms {} peak_memory_kib {}",
            self.expansions,
            self.states,
            self.transitions,
            self.depth,
            self.frontier,
            self.incomplete,
            self.wall_time.as_millis(),
            self.peak_memory_kib
                .map_or_else(|| "unknown".to_owned(), |kib| kib.to_string())
        );
        let _ = writeln!(
            out,
            "  merges ready {} awaiting_quorum {}",
            self.merges.ready, self.merges.awaiting_quorum
        );
        if self.liveness {
            let _ = writeln!(
                out,
                "  finished {} dead_ends {} bound_only {}",
                self.finished, self.dead_ends, self.bound_only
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
        self.write_traces(&mut out);
        out
    }

    fn write_traces(&self, out: &mut String) {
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
        if let Some(trace) = &self.dead_end_trace {
            let _ = writeln!(out, "  dead end after {} steps", trace.len());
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
        if let Some(trace) = &self.finish_trace {
            let _ = writeln!(out, "  shortest finish, {} steps", trace.len());
            render_trace(out, trace);
        }
        if let Some(trace) = &self.recovery_trace {
            let _ = writeln!(
                out,
                "  recovery after source primary loss, {} steps",
                trace.len()
            );
            render_trace(out, trace);
        }
    }

    #[must_use]
    pub fn reached(&self, situation: Situation) -> bool {
        self.reached
            .iter()
            .any(|(reached, _)| *reached == situation)
    }
}

pub fn render_trace(out: &mut String, trace: &[Action]) {
    for (step, action) in trace.iter().enumerate() {
        let _ = writeln!(out, "    {:>3}. {action}", step + 1);
    }
}

/// Follow the best ranked successor at each step until `goal` holds. A rank of
/// `None` forbids the action. Builds long deterministic prefixes where a
/// breadth-first drive would be too wide, for example seven-member groups.
pub fn drive_greedy(
    model: &Model<'_>,
    from: &World,
    goal: impl Fn(&World) -> bool,
    rank: impl Fn(&Action) -> Option<u8>,
    steps_max: usize,
) -> Option<(World, Vec<Action>)> {
    let mut world = from.clone();
    let mut path = Vec::new();
    while !goal(&world) {
        if path.len() >= steps_max {
            return None;
        }
        let (action, next) = model
            .expand(&world)
            .successors
            .into_iter()
            .filter_map(|(action, next)| rank(&action).map(|rank| (rank, (action, next))))
            .min_by_key(|(rank, _)| *rank)
            .map(|(_, successor)| successor)?;
        let violations = model.violations(&next);
        assert!(
            violations.is_empty(),
            "scripted action {action} after {path:?}: {violations:?}"
        );
        path.push(action);
        world = next;
    }
    Some((world, path))
}

fn peak_memory_kib() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find(|line| line.starts_with("VmHWM:"))?;
        line.split_whitespace().nth(1)?.parse().ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}
