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

use crate::headers::{CopyHistory, HeaderId, HeaderTable, Kind, SuffixSlot, Vote};
use crate::spec::{Guard, MessagePruning, SOURCE, Spec, StorageFault, TARGET, UserDurability};
use crate::state::{Disk, Entry, Memory, Message, Node, Status, World, Write};
use consensus::{
    MergeOutcome, MergeQuorums, MergedLog, PREPARE_QUEUE_CEILING, dvc_quorum_array_empty,
    empty_votes_max, merge_view_change,
};
use std::fmt;

/// One step of the model.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    Propose { node: u8, kind: Kind },
    Deliver { node: u8, message: Message },
    Write { node: u8 },
    IssueWrite { node: u8 },
    CompleteWrite { node: u8 },
    StartViewChange { node: u8 },
    ProbeExhausted { node: u8 },
    UnenteredJoin { node: u8 },
    Placeholder { node: u8, view: u32 },
    StartView { node: u8 },
    RepairBody { node: u8, op: u64 },
    BindRecoveryView { node: u8 },
    StateTransfer { node: u8 },
    Enter { node: u8 },
    Stage { source: u8, node: u8 },
    ExpireStage { node: u8 },
    Retire { node: u8 },
    Cancel,
    Crash { node: u8 },
    Restart { node: u8 },
    LoseStorage { node: u8 },
    LoseBody { node: u8, op: u64 },
}

/// Successors of one state, plus whether a bound pruned any action.
pub struct Expansion {
    pub successors: Vec<(Action, World)>,
    pub bounded: bool,
    pub merges: MergeTally,
}

/// How often the production merge started a view or waited for a quorum while expanding.
#[derive(Debug, Clone, Copy, Default)]
pub struct MergeTally {
    pub ready: u64,
    pub awaiting_quorum: u64,
}

impl MergeTally {
    pub const fn add(&mut self, other: Self) {
        self.ready += other.ready;
        self.awaiting_quorum += other.awaiting_quorum;
    }
}

pub struct Model<'a> {
    pub spec: &'a Spec,
    pub table: &'a HeaderTable,
}

impl fmt::Display for Action {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deliver { node, message } => {
                write!(formatter, "node {node} receives {message:?}")
            }
            other @ (Self::Propose { .. }
            | Self::Write { .. }
            | Self::IssueWrite { .. }
            | Self::CompleteWrite { .. }
            | Self::StartViewChange { .. }
            | Self::ProbeExhausted { .. }
            | Self::UnenteredJoin { .. }
            | Self::Placeholder { .. }
            | Self::StartView { .. }
            | Self::RepairBody { .. }
            | Self::BindRecoveryView { .. }
            | Self::StateTransfer { .. }
            | Self::Enter { .. }
            | Self::Stage { .. }
            | Self::ExpireStage { .. }
            | Self::Retire { .. }
            | Self::Cancel
            | Self::Crash { .. }
            | Self::Restart { .. }
            | Self::LoseStorage { .. }
            | Self::LoseBody { .. }) => write!(formatter, "{other:?}"),
        }
    }
}

impl Model<'_> {
    #[must_use]
    pub fn expand(&self, world: &World) -> Expansion {
        let mut expansion = Expansion {
            successors: Vec::new(),
            bounded: false,
            merges: MergeTally::default(),
        };
        for action in self.candidates(world) {
            if !self.worth_trying(world, &action) {
                continue;
            }
            match self.apply(world, &action, &mut expansion) {
                Some(next) if next != *world => {
                    expansion.successors.push((action, next));
                }
                _ => {}
            }
        }
        expansion
    }

    /// A cheap superset of the enabled actions, so the world is cloned only
    /// for actions that can change it.
    fn worth_trying(&self, world: &World, action: &Action) -> bool {
        match action {
            Action::Deliver { node, message } => self.relevant(world, *node, message),
            Action::RepairBody { node, op } => world
                .node(*node)
                .memory
                .entry(*op)
                .is_some_and(|entry| !entry.body),
            Action::Write { node } | Action::IssueWrite { node } => {
                let memory = &world.node(*node).memory;
                memory.write.is_none() && memory.log.iter().flatten().any(|entry| !entry.durable)
            }
            Action::CompleteWrite { node } => world.node(*node).memory.write.is_some(),
            Action::Crash { node } => world.budget.crashes > 0 && world.node(*node).up,
            Action::LoseStorage { .. } => {
                self.spec.storage_fault == StorageFault::WholeDisk
                    && world.budget.storage_losses > 0
            }
            Action::StartView { node } => {
                let memory = &world.node(*node).memory;
                memory.status == Status::ViewChange && self.is_primary(memory, *node)
            }
            Action::Propose { node, .. } => {
                let memory = &world.node(*node).memory;
                memory.status == Status::Normal && self.is_primary(memory, *node)
            }
            Action::StartViewChange { node } => matches!(
                world.node(*node).memory.status,
                Status::Normal | Status::ViewChange
            ),
            Action::ProbeExhausted { node } => {
                let state = world.node(*node);
                state.memory.status == Status::Recovering
                    && (state.disk.history == CopyHistory::Recorded || state.memory.fresh)
            }
            Action::BindRecoveryView { node } => {
                let state = world.node(*node);
                state.memory.status == Status::Recovering
                    && state.disk.history != CopyHistory::Recorded
                    && state.memory.floor.is_none()
            }
            Action::StateTransfer { node } => {
                let state = world.node(*node);
                state.memory.status == Status::Recovering
                    && state.disk.history != CopyHistory::Recorded
            }
            Action::Enter { node } => {
                let memory = &world.node(*node).memory;
                !self.cancel_stops_move(world)
                    && self.spec.is_target(*node)
                    && memory.epoch != Some(TARGET)
                    && memory.cut_committed
            }
            Action::Retire { node } => self.spec.is_source(*node) && !self.spec.is_target(*node),
            Action::UnenteredJoin { .. }
            | Action::Placeholder { .. }
            | Action::Stage { .. }
            | Action::ExpireStage { .. }
            | Action::Cancel
            | Action::Restart { .. }
            | Action::LoseBody { .. } => true,
        }
    }

    fn relevant(&self, world: &World, node: u8, message: &Message) -> bool {
        let memory = &world.node(node).memory;
        match message {
            Message::Prepare {
                epoch,
                view,
                header,
            } => {
                memory.status == Status::Normal
                    && self.epoch_matches(memory, *epoch)
                    && memory.view == *view
                    && self.table.op(*header) == memory.head() + 1
            }
            Message::PrepareOk { epoch, view, .. } => {
                memory.status == Status::Normal
                    && self.epoch_matches(memory, *epoch)
                    && memory.view == *view
                    && self.is_primary(memory, node)
            }
            Message::Commit {
                epoch,
                view,
                commit,
            } => {
                memory.status == Status::Normal
                    && self.epoch_matches(memory, *epoch)
                    && memory.view == *view
                    && *commit > memory.commit
            }
            Message::DoViewChange(vote) => {
                self.epoch_matches(memory, vote.epoch)
                    && vote.view >= memory.view
                    && memory
                        .epoch
                        .is_some_and(|epoch| self.spec.primary(epoch, vote.view) == node)
            }
            Message::StartView { epoch, view, .. } => {
                self.epoch_matches(memory, *epoch) && *view >= memory.view
            }
            Message::Install { .. } => {
                !self.cancel_stops_move(world)
                    && self.spec.is_target(node)
                    && memory.epoch != Some(TARGET)
            }
            Message::Body { header } => {
                self.spec.is_target(node)
                    && memory.epoch != Some(TARGET)
                    && memory
                        .entry(self.table.op(*header))
                        .is_some_and(|entry| entry.header == *header && !entry.body)
            }
            Message::Registration {
                to,
                from,
                challenge,
                ..
            } => *to == node && memory.challenges[usize::from(*from)] == Some(*challenge),
        }
    }

    fn candidates(&self, world: &World) -> Vec<Action> {
        let mut actions = Vec::new();
        for index in 0..world.nodes.len() {
            let node = u8::try_from(index).expect("node fits");
            self.node_candidates(world, node, &mut actions);
        }
        if self.spec.cancellation {
            actions.push(Action::Cancel);
        }
        actions
    }

    fn node_candidates(&self, world: &World, node: u8, actions: &mut Vec<Action>) {
        let state = world.node(node);
        if state.retired {
            return;
        }
        if !state.up {
            actions.push(Action::Restart { node });
            actions.push(Action::LoseStorage { node });
            return;
        }
        if self.spec.stage_expirations > 0
            && self.spec.is_target(node)
            && state.memory.epoch.is_none()
        {
            for &source in self.spec.source.nodes() {
                actions.push(Action::Stage { source, node });
            }
            if world.budget.stage_expirations > 0 {
                actions.push(Action::ExpireStage { node });
            }
        }
        for kind in [Kind::User, Kind::Handover, Kind::Confirm, Kind::LateUser] {
            actions.push(Action::Propose { node, kind });
        }
        if self.spec.cancellation {
            actions.push(Action::Propose {
                node,
                kind: Kind::Abandon,
            });
        }
        for message in &world.network {
            actions.push(Action::Deliver {
                node,
                message: message.clone(),
            });
        }
        for op in 1..=self.spec.op_max() {
            actions.push(Action::RepairBody { node, op });
            if self.spec.storage_fault == StorageFault::DataBlock
                && op <= self.spec.op_cut()
                && world.budget.storage_losses > 0
            {
                actions.push(Action::LoseBody { node, op });
            }
        }
        if !self.spec.guarded(Guard::UnenteredExcluded) {
            actions.push(Action::UnenteredJoin { node });
        }
        if state.memory.status == Status::Recovering {
            let last_view = self.spec.last_view(SOURCE).max(self.spec.last_view(TARGET));
            for view in state.memory.view..=last_view {
                actions.push(Action::Placeholder { node, view });
            }
        }
        if self.spec.split_writes {
            actions.push(Action::IssueWrite { node });
            actions.push(Action::CompleteWrite { node });
        } else {
            actions.push(Action::Write { node });
        }
        actions.extend([
            Action::StartViewChange { node },
            Action::ProbeExhausted { node },
            Action::StartView { node },
            Action::BindRecoveryView { node },
            Action::StateTransfer { node },
            Action::Enter { node },
            Action::Retire { node },
            Action::Crash { node },
            Action::LoseStorage { node },
        ]);
    }

    /// Apply `action`, or `None` when it is not enabled.
    fn apply(&self, world: &World, action: &Action, expansion: &mut Expansion) -> Option<World> {
        let mut next = world.clone();
        match action {
            Action::Propose { node, kind } => self.propose(&mut next, *node, *kind)?,
            Action::Deliver { node, message } => {
                self.deliver(&mut next, *node, message, expansion)?;
            }
            Action::Write { node } => {
                issue_write(&mut next, *node)?;
                self.complete_write(&mut next, *node)?;
            }
            Action::IssueWrite { node } => issue_write(&mut next, *node)?,
            Action::CompleteWrite { node } => self.complete_write(&mut next, *node)?,
            Action::StartViewChange { node } => {
                self.start_view_change(&mut next, *node, expansion)?;
            }
            Action::ProbeExhausted { node } => self.probe_exhausted(&mut next, *node, expansion)?,
            Action::UnenteredJoin { node } => self.unentered_join(&mut next, *node)?,
            Action::Placeholder { node, view } => self.empty_vote(&mut next, *node, *view)?,
            Action::StartView { node } => self.start_view(&mut next, *node, expansion)?,
            Action::RepairBody { node, op } => repair_body(&mut next, *node, *op)?,
            Action::BindRecoveryView { node } => self.bind_recovery_view(&mut next, *node)?,
            Action::StateTransfer { node } => self.state_transfer(&mut next, *node)?,
            Action::Enter { node } => self.enter(&mut next, *node)?,
            Action::Stage { source, node } => self.stage(&mut next, *source, *node)?,
            Action::ExpireStage { node } => Self::expire_stage(&mut next, *node)?,
            Action::Retire { node } => self.retire(&mut next, *node)?,
            Action::Cancel => self.cancel(&mut next)?,
            Action::Crash { node } => crash(&mut next, *node, self.spec)?,
            Action::Restart { node } => self.restart(&mut next, *node)?,
            Action::LoseStorage { node } => self.lose_storage(&mut next, *node)?,
            Action::LoseBody { node, op } => self.lose_body(&mut next, *node, *op)?,
        }
        self.settle(&mut next);
        if self.spec.pruning == MessagePruning::Enabled {
            self.prune(&mut next);
        }
        Some(next)
    }

    /// Sends a replica makes as soon as its state allows them. Sending early
    /// loses no behavior, since the network can still delay any message.
    fn settle(&self, world: &mut World) {
        for index in 0..world.nodes.len() {
            let node = u8::try_from(index).expect("node fits");
            if !world.node(node).up || world.node(node).retired {
                continue;
            }
            // A vote at or below the view fences nothing, since views only grow within a life.
            let memory = &mut world.node_mut(node).memory;
            if memory.voted <= memory.view {
                memory.voted = 0;
            }
            for op in 1..=self.spec.op_max() {
                let _ = self.ack(world, node, op);
            }
            while self.commit(world, node).is_some() {}
            let _ = self.send_install(world, node);
            for op in 1..=self.spec.op_cut() {
                let _ = self.send_body(world, node, op);
            }
            let _ = self.answer_probe(world, node);
        }
    }

    fn member(&self, epoch: u8, node: u8) -> Option<u8> {
        self.spec.configuration(epoch).member(node)
    }

    fn is_primary(&self, memory: &Memory, node: u8) -> bool {
        memory
            .epoch
            .is_some_and(|epoch| self.spec.primary(epoch, memory.view) == node)
    }

    fn epoch_matches(&self, memory: &Memory, epoch: u8) -> bool {
        memory.epoch == Some(epoch)
            || (!self.spec.guarded(Guard::VotesBoundToConfiguration) && memory.epoch.is_some())
    }

    fn propose(&self, world: &mut World, node: u8, kind: Kind) -> Option<()> {
        let stopped = self.cancel_stops_move(world);
        let reopen_requested = world.coordinator.cancelled;
        let state = world.node_mut(node);
        let memory = &mut state.memory;
        if memory.status != Status::Normal || !self.is_primary(memory, node) {
            return None;
        }
        let epoch = memory.epoch?;
        let head = memory.head();
        let op = head + 1;
        let parent = memory.entry(head).map(|entry| entry.header);
        let header = self.table.find(kind, op, parent)?;
        let cut_holds_handover = memory
            .entry(self.spec.op_cut())
            .is_some_and(|entry| self.table.kind(entry.header) == Kind::Handover);
        let allowed = match (epoch, kind) {
            (SOURCE, Kind::User) => true,
            (SOURCE, Kind::Handover) => !stopped && !reopen_requested,
            (SOURCE, Kind::Abandon) => reopen_requested,
            (SOURCE, Kind::LateUser) => {
                (cut_holds_handover && !self.spec.guarded(Guard::SealAfterCut))
                    || (memory.commit >= self.spec.op_cut()
                        && parent.is_some_and(|entry| self.table.kind(entry) == Kind::Abandon))
            }
            (TARGET, Kind::Confirm) => cut_holds_handover,
            (TARGET, Kind::LateUser) => !cut_holds_handover && op < self.spec.op_confirm(),
            _ => false,
        };
        if !allowed {
            return None;
        }
        memory.set_entry(
            op,
            Some(Entry {
                header,
                body: true,
                durable: false,
            }),
        );
        let view = memory.view;
        world.network.insert(Message::Prepare {
            epoch,
            view,
            header,
        });
        Some(())
    }

    fn deliver(
        &self,
        world: &mut World,
        node: u8,
        message: &Message,
        expansion: &mut Expansion,
    ) -> Option<()> {
        match message {
            Message::Prepare {
                epoch,
                view,
                header,
            } => self.on_prepare(world, node, *epoch, *view, *header),
            Message::PrepareOk {
                epoch,
                view,
                header,
                member,
            } => self.on_prepare_ok(world, node, *epoch, *view, *header, *member),
            Message::Commit {
                epoch,
                view,
                commit,
            } => self.on_commit(world, node, *epoch, *view, *commit),
            Message::DoViewChange(vote) => self.on_vote(world, node, vote, expansion),
            Message::StartView {
                epoch,
                view,
                log,
                commit,
            } => self.on_start_view(world, node, *epoch, *view, log, *commit),
            Message::Install { log } => self.on_install(world, node, log),
            Message::Body { header } => self.on_body(world, node, *header),
            Message::Registration {
                to,
                from,
                challenge,
                life,
            } => (*to == node)
                .then(|| self.on_registration(world, node, *from, *challenge, *life))
                .flatten(),
        }
    }

    fn on_prepare(
        &self,
        world: &mut World,
        node: u8,
        epoch: u8,
        view: u32,
        header: HeaderId,
    ) -> Option<()> {
        let memory = &mut world.node_mut(node).memory;
        if memory.status != Status::Normal
            || !self.epoch_matches(memory, epoch)
            || memory.view != view
            || self.is_primary(memory, node)
        {
            return None;
        }
        let op = self.table.op(header);
        let head = memory.head();
        if op != head + 1 || self.table.parent(header) != memory.entry(head).map(|e| e.header) {
            return None;
        }
        memory.set_entry(
            op,
            Some(Entry {
                header,
                body: true,
                durable: false,
            }),
        );
        Some(())
    }

    fn on_prepare_ok(
        &self,
        world: &mut World,
        node: u8,
        epoch: u8,
        view: u32,
        header: HeaderId,
        member: u8,
    ) -> Option<()> {
        let memory = &mut world.node_mut(node).memory;
        if memory.status != Status::Normal
            || !self.epoch_matches(memory, epoch)
            || memory.view != view
            || !self.is_primary(memory, node)
        {
            return None;
        }
        let op = self.table.op(header);
        if op <= memory.commit
            || memory.entry(op)?.header != header
            || usize::from(member) >= usize::from(self.spec.configuration(memory.epoch?).len())
        {
            return None;
        }
        memory.acks[usize::try_from(op - 1).ok()?] |= 1 << member;
        Some(())
    }

    fn on_commit(
        &self,
        world: &mut World,
        node: u8,
        epoch: u8,
        view: u32,
        commit: u64,
    ) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let memory = &mut world.node_mut(node).memory;
        if memory.status != Status::Normal
            || !self.epoch_matches(memory, epoch)
            || memory.view != view
            || self.is_primary(memory, node)
            || commit <= memory.commit
        {
            return None;
        }
        memory.commit = commit;
        self.note_cut(memory, op_cut);
        Some(())
    }

    fn note_cut(&self, memory: &mut Memory, op_cut: u64) {
        let holds_cut = memory
            .entry(op_cut)
            .is_some_and(|entry| self.table.kind(entry.header) == Kind::Handover);
        if holds_cut && memory.commit >= op_cut {
            memory.cut_committed = true;
        }
    }

    fn needs_durable(&self, header: HeaderId) -> bool {
        match self.table.kind(header) {
            Kind::User | Kind::LateUser => self.spec.user_durability == UserDurability::Persisted,
            Kind::Handover => self.spec.guarded(Guard::HandoverDurable),
            Kind::Abandon | Kind::Confirm => true,
        }
    }

    /// Whether this replica may count `op` as written, for its own ack or the
    /// primary's.
    fn ackable(&self, memory: &Memory, op: u64) -> bool {
        let Some(entry) = memory.entry(op) else {
            return false;
        };
        if !entry.body || (1..op).any(|lower| memory.entry(lower).is_none_or(|e| !e.body)) {
            return false;
        }
        if self.needs_durable(entry.header) && !entry.durable {
            return false;
        }
        if self.table.kind(entry.header) == Kind::Abandon
            || self.table.kind(entry.header) == Kind::Handover
                && self.spec.guarded(Guard::HandoverDurable)
        {
            return (1..=op).all(|lower| memory.entry(lower).is_some_and(|e| e.durable));
        }
        true
    }

    fn ack(&self, world: &mut World, node: u8, op: u64) -> Option<()> {
        let memory = &world.node(node).memory;
        if memory.status != Status::Normal || self.is_primary(memory, node) {
            return None;
        }
        if memory.view < memory.voted && self.spec.guarded(Guard::VotedViewFencesAcks) {
            return None;
        }
        let epoch = memory.epoch?;
        if !self.ackable(memory, op) {
            return None;
        }
        let message = Message::PrepareOk {
            epoch,
            view: memory.view,
            header: memory.entry(op)?.header,
            member: self.member(epoch, node)?,
        };
        world.network.insert(message);
        Some(())
    }

    fn commit(&self, world: &mut World, node: u8) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let memory = &world.node(node).memory;
        if memory.status != Status::Normal || !self.is_primary(memory, node) {
            return None;
        }
        let epoch = memory.epoch?;
        let next = memory.commit + 1;
        if next > memory.head() {
            return None;
        }
        let own = if self.ackable(memory, next) {
            1u32 << self.member(epoch, node)?
        } else {
            0
        };
        let acks = memory.acks[usize::try_from(next - 1).ok()?] | own;
        if (acks.count_ones() as usize) < self.spec.write_quorum(epoch) {
            return None;
        }
        let prefix: Vec<HeaderId> = (1..=next)
            .map(|op| memory.entry(op).map(|entry| entry.header))
            .collect::<Option<_>>()?;
        let view = memory.view;
        let memory = &mut world.node_mut(node).memory;
        memory.commit = next;
        memory.acks[usize::try_from(next - 1).ok()?] = 0;
        self.note_cut(memory, op_cut);
        world.network.insert(Message::Commit {
            epoch,
            view,
            commit: next,
        });
        self.record(world, epoch, &prefix);
        Some(())
    }

    fn record(&self, world: &mut World, epoch: u8, prefix: &[HeaderId]) {
        for (index, header) in prefix.iter().enumerate() {
            let op = index as u64 + 1;
            match world.history.committed[index] {
                None => {
                    world.history.committed[index] = Some(*header);
                    world.history.committed_in[index] = Some(epoch);
                    if self.table.kind(*header) == Kind::User {
                        world.history.acknowledged.entry(op - 1).or_insert(*header);
                    }
                }
                Some(first) if first != *header => {
                    if !self.loss_allowed(world, first) {
                        world
                            .history
                            .conflicting_commit
                            .get_or_insert((op, first, *header));
                    }
                }
                Some(_) => {}
            }
        }
    }

    /// `replicated` durability already allows a buffered ordinary write that
    /// every holder lost to be replaced. Nothing the cut protects qualifies.
    fn loss_allowed(&self, world: &World, header: HeaderId) -> bool {
        self.spec.user_durability == UserDurability::Replicated
            && self.table.kind(header) == Kind::LateUser
            && !world
                .nodes
                .iter()
                .any(|node| holds(node, self.table.op(header), header))
    }

    fn start_view_change(
        &self,
        world: &mut World,
        node: u8,
        expansion: &mut Expansion,
    ) -> Option<()> {
        let memory = &world.node(node).memory;
        if !matches!(memory.status, Status::Normal | Status::ViewChange) {
            return None;
        }
        let epoch = memory.epoch?;
        if !self.spec.spontaneous_view_changes && self.view_served(world, epoch, memory.view) {
            return None;
        }
        let view = memory.view + 1;
        if view > self.spec.last_view(epoch) {
            expansion.bounded = true;
            return None;
        }
        self.begin_view_change(world, node, epoch, view);
        Some(())
    }

    /// The primary of `view` is up and serving it, so no timeout fires.
    fn view_served(&self, world: &World, epoch: u8, view: u32) -> bool {
        let primary = world.node(self.spec.primary(epoch, view));
        primary.up
            && primary.memory.epoch == Some(epoch)
            && primary.memory.view == view
            && primary.memory.status == Status::Normal
            && !(self.spec.guarded(Guard::RefusalLeavesView)
                && self.quorum_fenced(world, epoch, view))
    }

    /// Fenced members' heartbeat replies are flagged, so the primary counts only
    /// unfenced ones, itself included, and steps down below a write quorum.
    fn quorum_fenced(&self, world: &World, epoch: u8, view: u32) -> bool {
        let (mut fenced, mut unfenced) = (0, 0);
        for &member in self.spec.configuration(epoch).nodes() {
            let state = world.node(member);
            let memory = &state.memory;
            if state.up
                && memory.epoch == Some(epoch)
                && memory.view == view
                && memory.status == Status::Normal
            {
                if memory.voted > memory.view {
                    fenced += 1;
                } else {
                    unfenced += 1;
                }
            }
        }
        fenced > 0 && unfenced < self.spec.write_quorum(epoch)
    }

    /// Some primary of `epoch` serves its view and would answer a probe.
    fn any_view_served(&self, world: &World, epoch: u8) -> bool {
        world.nodes.iter().enumerate().any(|(index, node)| {
            let id = u8::try_from(index).expect("node fits");
            node.up
                && node.memory.epoch == Some(epoch)
                && node.memory.status == Status::Normal
                && self.spec.primary(epoch, node.memory.view) == id
        })
    }

    fn begin_view_change(&self, world: &mut World, node: u8, epoch: u8, view: u32) {
        let state = world.node_mut(node);
        state.memory.view = view;
        state.memory.status = Status::ViewChange;
        state.memory.reset_view_state();
        state.memory.voted = state.memory.voted.max(view);
        state.disk.view = state.disk.view.max(view);
        let vote = self.build_vote(state, node, epoch, view);
        if self.spec.primary(epoch, view) == node {
            let member = usize::from(vote.member);
            state.memory.votes[member] = Some(vote.clone());
        }
        world.network.insert(Message::DoViewChange(vote));
    }

    fn build_vote(&self, state: &Node, node: u8, epoch: u8, view: u32) -> Vote {
        let memory = &state.memory;
        let op = memory.head();
        let commit = memory.commit.min(op);
        let slots = vote_slots(commit, op, |op| {
            memory.entry(op).map(|entry| (entry.header, entry.body))
        });
        Vote {
            epoch,
            view,
            member: self.member(epoch, node).expect("voter is a member"),
            log_view: memory.log_view,
            op,
            commit,
            untrusted: memory.untrusted || memory.recovering,
            scanned: true,
            slots,
            life: state.life,
            history: CopyHistory::Recorded,
        }
    }

    fn probe_exhausted(
        &self,
        world: &mut World,
        node: u8,
        expansion: &mut Expansion,
    ) -> Option<()> {
        let state = world.node(node);
        if state.memory.status != Status::Recovering
            || (state.disk.history != CopyHistory::Recorded && !state.memory.fresh)
        {
            return None;
        }
        let epoch = state.memory.epoch?;
        if !self.spec.spontaneous_view_changes && self.any_view_served(world, epoch) {
            return None;
        }
        let view = state.memory.view + 1;
        if view > self.spec.last_view(epoch) {
            expansion.bounded = true;
            return None;
        }
        let untrusted =
            state.memory.rejoined && self.spec.user_durability == UserDurability::Replicated;
        world.node_mut(node).memory.untrusted |= untrusted;
        self.register_recovered(world, node, epoch);
        self.begin_view_change(world, node, epoch, view);
        Some(())
    }

    /// A recovering replica barred from electing answers a view change with
    /// a vote that holds no log, where a recovered log can be untrusted or
    /// the replica holds no history record, which the vote then reports.
    fn empty_vote(&self, world: &mut World, node: u8, view: u32) -> Option<()> {
        let state = world.node(node);
        let memory = &state.memory;
        let unrecorded = state.disk.history != CopyHistory::Recorded;
        let incomplete = self.spec.user_durability == UserDurability::Replicated || unrecorded;
        if memory.status != Status::Recovering || !incomplete || view < memory.view {
            return None;
        }
        let epoch = memory.epoch?;
        if self.spec.primary(epoch, view) == node {
            return None;
        }
        // Under suspicion a withdrawn `StartViewChange` can ask for a view nobody votes in.
        let asked = self.spec.spontaneous_view_changes
            || world.network.iter().any(|message| {
                matches!(message, Message::DoViewChange(vote) if vote.epoch == epoch && vote.view == view)
            });
        if !asked {
            return None;
        }
        let vote = Vote {
            epoch,
            view,
            member: self.member(epoch, node)?,
            log_view: 0,
            op: 0,
            commit: 0,
            untrusted: true,
            scanned: false,
            slots: Vec::new(),
            life: world.node(node).life,
            history: state.disk.history,
        };
        let memory = &mut world.node_mut(node).memory;
        memory.voted = memory.voted.max(view);
        world.network.insert(Message::DoViewChange(vote));
        Some(())
    }

    /// Only reachable with [`Guard::UnenteredExcluded`] disabled: a learner of
    /// the target acts as a target member with whatever it staged, without
    /// having entered.
    fn unentered_join(&self, world: &mut World, node: u8) -> Option<()> {
        if self.spec.guarded(Guard::UnenteredExcluded) || !self.spec.is_target(node) {
            return None;
        }
        let memory = &mut world.node_mut(node).memory;
        if memory.epoch.is_some() || memory.status != Status::Learner {
            return None;
        }
        memory.epoch = Some(TARGET);
        memory.status = Status::Normal;
        memory.view = self.spec.start_view(TARGET);
        memory.log_view = 0;
        memory.commit = 0;
        memory.voted = 0;
        memory.reset_view_state();
        Some(())
    }

    fn on_vote(
        &self,
        world: &mut World,
        node: u8,
        vote: &Vote,
        expansion: &mut Expansion,
    ) -> Option<()> {
        let memory = &world.node(node).memory;
        if !self.epoch_matches(memory, vote.epoch) {
            return None;
        }
        let sender = self.spec.configuration(vote.epoch).node(vote.member)?;
        if sender != node
            && self.spec.guarded(Guard::StaleVotesRefused)
            && memory.known[usize::from(sender)] != Some(vote.life)
        {
            return Self::challenge(world, node, sender, vote.life);
        }
        if !matches!(memory.status, Status::Normal | Status::ViewChange) {
            return None;
        }
        let epoch = memory.epoch?;
        if self.spec.primary(epoch, vote.view) != node || vote.view < memory.view {
            return None;
        }
        if usize::from(vote.member) >= usize::from(self.spec.configuration(epoch).len()) {
            return None;
        }
        if vote.view > memory.view {
            if is_empty_vote(vote) {
                return None;
            }
            if vote.view > self.spec.last_view(epoch) {
                expansion.bounded = true;
                return None;
            }
            self.begin_view_change(world, node, epoch, vote.view);
        }
        let memory = &mut world.node_mut(node).memory;
        if memory.status != Status::ViewChange {
            return None;
        }
        let slot = &mut memory.votes[usize::from(vote.member)];
        if slot
            .as_ref()
            .is_some_and(|seated| !is_empty_vote(seated) || is_empty_vote(vote))
        {
            return None;
        }
        *slot = Some(vote.clone());
        Some(())
    }

    /// The receiver refuses a vote from a life it has not registered and
    /// challenges the sender. Whichever life of the sender holds it answers.
    fn challenge(world: &mut World, node: u8, sender: u8, life: u8) -> Option<()> {
        let peer = usize::from(sender);
        // The current life answers a challenge for an older life's vote, which re-registers nothing.
        if world.node(node).memory.known[peer].is_some_and(|known| life <= known) {
            return None;
        }
        let challenge = if let Some(outstanding) = world.node(node).memory.challenges[peer] {
            outstanding
        } else {
            let minted = world.budget.challenges_minted;
            world.budget.challenges_minted = minted.checked_add(1)?;
            world.node_mut(node).memory.challenges[peer] = Some(minted);
            minted
        };
        let answerer = world.node(sender);
        if answerer.up && !answerer.retired {
            let life = answerer.life;
            world.network.insert(Message::Registration {
                to: node,
                from: sender,
                challenge,
                life,
            });
        }
        Some(())
    }

    fn on_registration(
        &self,
        world: &mut World,
        node: u8,
        from: u8,
        challenge: u8,
        life: u8,
    ) -> Option<()> {
        let memory = &mut world.node_mut(node).memory;
        if memory.challenges[usize::from(from)] != Some(challenge) {
            return None;
        }
        memory.challenges[usize::from(from)] = None;
        self.register(memory, from, life);
        Some(())
    }

    /// Writes `peer`'s registered life. A new life unseats every vote its
    /// earlier life left seated here.
    fn register(&self, memory: &mut Memory, peer: u8, life: u8) {
        let previous = memory.known[usize::from(peer)].replace(life);
        let replaced = previous.is_some_and(|previous| previous != life);
        if replaced && self.spec.guarded(Guard::NewLifeUnseatsVotes) {
            let member = memory.epoch.and_then(|epoch| self.member(epoch, peer));
            if let Some(member) = member {
                memory.votes[usize::from(member)] = None;
            }
        }
    }

    /// Registers, into an empty entry, each voter that answered this node's
    /// recovery probe, with the life that answered.
    fn fill(&self, world: &mut World, node: u8) {
        let Some(epoch) = world.node(node).memory.epoch else {
            return;
        };
        let clears = self.spec.guarded(Guard::FillClearsChallenge);
        for &peer in self.spec.configuration(epoch).nodes() {
            if peer == node || !Self::answers_probe(world, peer, epoch) {
                continue;
            }
            let life = world.node(peer).life;
            let memory = &mut world.node_mut(node).memory;
            let index = usize::from(peer);
            if memory.known[index].is_none() {
                memory.known[index] = Some(life);
                if clears {
                    memory.challenges[index] = None;
                }
            }
        }
    }

    fn answers_probe(world: &World, peer: u8, epoch: u8) -> bool {
        let responder = world.node(peer);
        responder.up && !responder.retired && responder.memory.epoch == Some(epoch)
    }

    /// `unrecorded` counts the seated placeholders stamped without a history
    /// record, each of which widens the empty-vote cap after the first.
    pub fn merge_quorums(&self, epoch: u8, unrecorded: usize, gone: usize) -> MergeQuorums {
        MergeQuorums {
            view_change: self.spec.election_quorum(epoch),
            nack_prepare: self.spec.absence_quorum(epoch),
            replica_count: usize::from(self.spec.configuration(epoch).len()),
            prepare_queue_ceiling: PREPARE_QUEUE_CEILING as u64,
            absence_nacks: true,
            empty_votes_max: match self.spec.user_durability {
                UserDurability::Persisted => {
                    empty_votes_max(self.spec.write_quorum(epoch), unrecorded, gone)
                }
                UserDurability::Replicated => usize::from(self.spec.configuration(epoch).len()),
            },
            unservable_discards: false,
        }
    }

    fn start_view(&self, world: &mut World, node: u8, expansion: &mut Expansion) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let memory = &world.node(node).memory;
        if memory.status != Status::ViewChange || !self.is_primary(memory, node) {
            return None;
        }
        let epoch = memory.epoch?;
        let mut quorum = dvc_quorum_array_empty();
        for vote in memory.votes.iter().flatten() {
            quorum[usize::from(vote.member)] = Some(vote.decode(self.table));
        }
        let placeholders = memory
            .votes
            .iter()
            .flatten()
            .filter(|vote| is_empty_vote(vote));
        let unrecorded = placeholders
            .clone()
            .filter(|vote| vote.history == CopyHistory::Unbuilt)
            .count();
        let gone = placeholders
            .filter(|vote| vote.history == CopyHistory::Gone)
            .count();
        let merged = match merge_view_change(&quorum, self.merge_quorums(epoch, unrecorded, gone)) {
            MergeOutcome::Ready(merged) => merged,
            MergeOutcome::AwaitingQuorum => {
                expansion.merges.awaiting_quorum += 1;
                return None;
            }
            MergeOutcome::AwaitingRepair { .. } | MergeOutcome::Deadlocked { .. } => return None,
        };
        if merged.op_head < memory.commit {
            return None;
        }
        let log = self.chain(&merged)?;
        let entries = gather_bodies(world, node, &log)?;
        expansion.merges.ready += 1;
        let view = memory.view;
        let state = world.node_mut(node);
        install_log(&mut state.memory, &entries);
        state.memory.status = Status::Normal;
        state.memory.log_view = view;
        state.memory.commit = state.memory.commit.max(merged.commit_max);
        state.memory.untrusted = false;
        state.memory.rejoined = false;
        state.memory.reset_view_state();
        self.note_cut(&mut state.memory, op_cut);
        settle_log_view(state);
        let commit = state.memory.commit;
        world.network.insert(Message::StartView {
            epoch,
            view,
            log,
            commit,
        });
        Some(())
    }

    /// Header ids `1..=op_head` of a merged log: the canonical suffix, then the
    /// parent chain below its floor.
    fn chain(&self, merged: &MergedLog) -> Option<Vec<HeaderId>> {
        if merged.op_head == 0 {
            return Some(Vec::new());
        }
        let mut descending: Vec<HeaderId> = merged
            .headers
            .iter()
            .map(|header| self.table.id_of(header))
            .collect::<Option<_>>()?;
        while let Some(lowest) = descending.last().copied() {
            match self.table.parent(lowest) {
                Some(parent) => descending.push(parent),
                None => break,
            }
        }
        descending.reverse();
        (descending.len() as u64 == merged.op_head).then_some(descending)
    }

    fn answer_probe(&self, world: &mut World, node: u8) -> Option<()> {
        let memory = &world.node(node).memory;
        if memory.status != Status::Normal || !self.is_primary(memory, node) {
            return None;
        }
        let epoch = memory.epoch?;
        let waiting = world.nodes.iter().any(|other| {
            other.up
                && other.memory.status == Status::Recovering
                && other.memory.epoch == Some(epoch)
        });
        if !waiting {
            return None;
        }
        let log: Vec<HeaderId> = (1..=memory.head())
            .map(|op| memory.entry(op).map(|entry| entry.header))
            .collect::<Option<_>>()?;
        let message = Message::StartView {
            epoch,
            view: memory.view,
            log,
            commit: memory.commit,
        };
        world.network.insert(message);
        Some(())
    }

    fn on_start_view(
        &self,
        world: &mut World,
        node: u8,
        epoch: u8,
        view: u32,
        log: &[HeaderId],
        commit: u64,
    ) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let state = world.node(node);
        let memory = &state.memory;
        if !self.epoch_matches(memory, epoch)
            || state.disk.history != CopyHistory::Recorded
            || view < memory.view
            || self.spec.primary(memory.epoch?, view) == node
            || memory.status == Status::Learner
            || (memory.status == Status::Normal && memory.log_view == view)
        {
            return None;
        }
        let mut entries = Vec::with_capacity(log.len());
        for (index, header) in log.iter().enumerate() {
            let op = index as u64 + 1;
            entries.push(match memory.entry(op) {
                Some(entry) if entry.header == *header => *entry,
                _ => Entry {
                    header: *header,
                    body: false,
                    durable: false,
                },
            });
        }
        let recovering = memory.status == Status::Recovering;
        let memory_epoch = memory.epoch?;
        let state = world.node_mut(node);
        install_log(&mut state.memory, &entries);
        state.memory.view = view;
        state.memory.log_view = view;
        state.memory.status = Status::Normal;
        state.memory.commit = state.memory.commit.max(commit);
        state.memory.untrusted = false;
        state.memory.rejoined = false;
        state.memory.reset_view_state();
        state.disk.view = state.disk.view.max(view);
        self.note_cut(&mut state.memory, op_cut);
        settle_log_view(state);
        if recovering {
            self.register_recovered(world, node, memory_epoch);
        }
        Some(())
    }

    fn state_transfer(&self, world: &mut World, node: u8) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let state = world.node(node);
        if state.memory.status != Status::Recovering || state.disk.history == CopyHistory::Recorded
        {
            return None;
        }
        let epoch = state.memory.epoch?;
        let floor = state.memory.view.max(state.memory.floor?);
        let donor = world.nodes.iter().enumerate().find_map(|(index, other)| {
            let index = u8::try_from(index).ok()?;
            (other.up
                && other.memory.status == Status::Normal
                && other.memory.epoch == Some(epoch)
                && other.memory.view >= floor
                && self.is_primary(&other.memory, index))
            .then_some(other.memory.clone())
        })?;
        let untrusted = self.spec.guarded(Guard::LostStorageUntrusted);
        let through = if untrusted {
            donor.head()
        } else {
            donor.commit
        };
        let entries: Vec<Entry> = (1..=through)
            .map(|op| {
                donor.entry(op).map(|entry| Entry {
                    header: entry.header,
                    body: entry.body && op <= donor.commit,
                    durable: false,
                })
            })
            .collect::<Option<_>>()?;
        let state = world.node_mut(node);
        install_log(&mut state.memory, &entries);
        state.memory.view = donor.view;
        state.memory.log_view = donor.view;
        state.memory.status = Status::Normal;
        state.memory.commit = donor.commit;
        state.memory.recovering = untrusted;
        state.memory.reset_view_state();
        state.disk.view = state.disk.view.max(donor.view);
        self.note_cut(&mut state.memory, op_cut);
        settle_log_view(state);
        Some(())
    }

    /// A wiped voter binds its view floor once every other voter answered
    /// its probe, each having registered this life to answer.
    fn bind_recovery_view(&self, world: &mut World, node: u8) -> Option<()> {
        let state = world.node(node);
        if state.memory.status != Status::Recovering
            || state.disk.history == CopyHistory::Recorded
            || state.memory.floor.is_some()
        {
            return None;
        }
        let epoch = state.memory.epoch?;
        let floor = self.recovery_view(world, node, epoch)?;
        let members = self
            .spec
            .configuration(epoch)
            .nodes()
            .iter()
            .map(|&voter| world.node(voter));
        let fresh = members
            .clone()
            .all(|voter| voter.disk.history != CopyHistory::Recorded)
            && members
                .filter(|voter| voter.disk.history == CopyHistory::Gone)
                .count()
                < self.spec.write_quorum(epoch);
        let state = world.node_mut(node);
        state.memory.floor = Some(floor);
        state.memory.fresh = fresh;
        state.memory.recovering |= fresh;
        state.memory.view = state.memory.view.max(floor);
        state.disk.view = state.disk.view.max(floor);
        self.register_recovered(world, node, epoch);
        Some(())
    }

    /// The floor a wiped voter learns once every other voter answered its
    /// probe, each naming its durable view, as `VsrConsensus::record_recovery_view` binds it.
    fn recovery_view(&self, world: &World, node: u8, epoch: u8) -> Option<u32> {
        let configuration = self.spec.configuration(epoch);
        let mut responders = 0;
        let mut highest = 0;
        for &other in configuration.nodes().iter().filter(|other| **other != node) {
            let responder = world.node(other);
            if !responder.up || responder.retired || responder.memory.epoch != Some(epoch) {
                continue;
            }
            responders += 1;
            highest = highest.max(responder.disk.view);
        }
        (responders + 1 == usize::from(configuration.len())).then_some(highest)
    }

    /// Every responder answered the probe only after registering this life,
    /// and this node fills its own registry from their replies.
    fn register_recovered(&self, world: &mut World, node: u8, epoch: u8) {
        let life = world.node(node).life;
        for &peer in self.spec.configuration(epoch).nodes() {
            if peer == node || !Self::answers_probe(world, peer, epoch) {
                continue;
            }
            let responder = &mut world.node_mut(peer).memory;
            if responder.known[usize::from(node)] != Some(life) {
                responder.challenges[usize::from(node)] = None;
                self.register(responder, node, life);
            }
        }
        self.fill(world, node);
    }

    fn knows_cut(&self, memory: &Memory) -> bool {
        if self.spec.guarded(Guard::InstallCommittedCut) {
            return memory.cut_committed;
        }
        memory
            .entry(self.spec.op_cut())
            .is_some_and(|entry| self.table.kind(entry.header) == Kind::Handover)
    }

    fn send_install(&self, world: &mut World, node: u8) -> Option<()> {
        let memory = &world.node(node).memory;
        if self.cancel_stops_move(world) || !self.knows_cut(memory) {
            return None;
        }
        let log: Vec<HeaderId> = (1..=self.spec.op_cut())
            .map(|op| memory.entry(op).map(|entry| entry.header))
            .collect::<Option<_>>()?;
        world.network.insert(Message::Install { log });
        Some(())
    }

    fn send_body(&self, world: &mut World, node: u8, op: u64) -> Option<()> {
        let memory = &world.node(node).memory;
        if self.cancel_stops_move(world) || op > self.spec.op_cut() || !self.knows_cut(memory) {
            return None;
        }
        let entry = memory.entry(op)?;
        if !entry.body {
            return None;
        }
        let header = entry.header;
        world.network.insert(Message::Body { header });
        Some(())
    }

    fn on_install(&self, world: &mut World, node: u8, log: &[HeaderId]) -> Option<()> {
        if self.cancel_stops_move(world) || !self.spec.is_target(node) {
            return None;
        }
        let memory = &mut world.node_mut(node).memory;
        if memory.epoch == Some(TARGET) {
            return None;
        }
        for (index, header) in log.iter().enumerate() {
            let op = index as u64 + 1;
            if memory.entry(op).is_none_or(|entry| entry.header != *header) {
                memory.set_entry(
                    op,
                    Some(Entry {
                        header: *header,
                        body: false,
                        durable: false,
                    }),
                );
            }
        }
        memory.cut_committed = true;
        Some(())
    }

    fn on_body(&self, world: &mut World, node: u8, header: HeaderId) -> Option<()> {
        if !self.spec.is_target(node) {
            return None;
        }
        let memory = &mut world.node_mut(node).memory;
        if memory.epoch == Some(TARGET) {
            return None;
        }
        let entry = memory.entry_mut(self.table.op(header))?;
        if entry.header != header || entry.body {
            return None;
        }
        entry.body = true;
        entry.durable = false;
        Some(())
    }

    fn stage(&self, world: &mut World, source: u8, node: u8) -> Option<()> {
        let donor = world.node(source);
        if self.cancel_stops_move(world)
            || !donor.up
            || donor.memory.epoch != Some(SOURCE)
            || donor.memory.commit == 0
        {
            return None;
        }
        let entry = *donor.memory.entry(1)?;
        if !entry.body || self.table.kind(entry.header) != Kind::User {
            return None;
        }
        let target = world.node_mut(node);
        if target.memory.entry(1).is_some() || target.memory.cut_committed {
            return None;
        }
        target.memory.set_entry(
            1,
            Some(Entry {
                durable: false,
                ..entry
            }),
        );
        Some(())
    }

    fn expire_stage(world: &mut World, node: u8) -> Option<()> {
        let target = world.node_mut(node);
        if target.memory.cut_committed || target.memory.entry(1).is_none() {
            return None;
        }
        target.memory.set_entry(1, None);
        target.disk.log[0] = None;
        target.disk.generation = target.disk.generation.checked_add(1)?;
        world.budget.stage_expirations -= 1;
        Some(())
    }

    fn enter(&self, world: &mut World, node: u8) -> Option<()> {
        let op_cut = self.spec.op_cut();
        if self.cancel_stops_move(world) || !self.spec.is_target(node) {
            return None;
        }
        let state = world.node(node);
        let memory = &state.memory;
        if memory.epoch == Some(TARGET) || !memory.cut_committed {
            return None;
        }
        let cut = memory.entry(op_cut)?;
        if self.table.kind(cut.header) != Kind::Handover {
            return None;
        }
        let durable = self.spec.guarded(Guard::EntryAfterDurableInstall);
        for op in 1..=op_cut {
            let entry = memory.entry(op)?;
            if durable && !(entry.body && entry.durable) {
                return None;
            }
        }
        let view = self.spec.start_view(TARGET);
        let state = world.node_mut(node);
        state.memory.truncate_above(op_cut);
        state.memory.epoch = Some(TARGET);
        state.memory.status = Status::Normal;
        state.memory.view = view;
        state.memory.log_view = view;
        state.memory.commit = op_cut;
        state.memory.untrusted = false;
        state.memory.rejoined = false;
        state.memory.voted = 0;
        state.memory.reset_view_state();
        let skip = usize::try_from(op_cut).ok()?;
        for slot in state.disk.log.iter_mut().skip(skip) {
            *slot = None;
        }
        state.disk.epoch = Some(TARGET);
        state.disk.view = view;
        state.disk.log_view = view;
        state.disk.commit = op_cut;
        state.disk.cut_committed = true;
        state.disk.history = CopyHistory::Recorded;
        Some(())
    }

    fn retire(&self, world: &mut World, node: u8) -> Option<()> {
        if !self.spec.is_source(node) || self.spec.is_target(node) {
            return None;
        }
        let allowed = if self.spec.guarded(Guard::RetireAfterConfirmation) {
            self.confirmation_witnessed(world)
        } else {
            world
                .nodes
                .iter()
                .any(|other| other.up && other.memory.cut_committed)
        };
        if !allowed {
            return None;
        }
        let spec = self.spec;
        let state = world.node_mut(node);
        state.retired = true;
        state.up = false;
        state.disk = Disk::empty(spec);
        state.memory = Memory::empty(spec);
        Some(())
    }

    /// The coordinator saw the confirmation commit and enough targets hold the
    /// confirmed history durably, read directly from them.
    pub fn confirmation_witnessed(&self, world: &World) -> bool {
        let op_confirm = self.spec.op_confirm();
        let Some(confirmation) = world
            .nodes
            .iter()
            .filter(|other| {
                other.up && other.memory.epoch == Some(TARGET) && other.memory.commit >= op_confirm
            })
            .filter_map(|other| other.memory.entry(op_confirm))
            .find(|entry| self.table.kind(entry.header) == Kind::Confirm)
            .map(|entry| entry.header)
        else {
            return false;
        };
        let bodies = self.spec.guarded(Guard::WitnessHoldsBodies);
        let witnesses = world
            .nodes
            .iter()
            .enumerate()
            .filter(|(index, other)| {
                let node = u8::try_from(*index).expect("node fits");
                let mut expected = Some(confirmation);
                self.spec.is_target(node)
                    && other.up
                    && other.disk.epoch == Some(TARGET)
                    && other.disk.history == CopyHistory::Recorded
                    && (1..=op_confirm).rev().all(|op| {
                        other.disk.entry(op).is_some_and(|(header, body)| {
                            let matches = expected == Some(header) && (body || !bodies);
                            expected = self.table.parent(header);
                            matches
                        })
                    })
            })
            .take(self.spec.retirement_witnesses())
            .count();
        witnesses >= self.spec.retirement_witnesses()
    }

    /// A request that the source reopen the cut. What commits at the cut
    /// settles the outcome, so the request alone changes no replica.
    fn cancel(&self, world: &mut World) -> Option<()> {
        if world.coordinator.cancelled {
            return None;
        }
        world.coordinator.cancelled = true;
        if self.spec.guarded(Guard::CancelSettledByCut) {
            return Some(());
        }
        let spec = self.spec;
        for (index, state) in world.nodes.iter_mut().enumerate() {
            let node = u8::try_from(index).expect("node fits");
            let entered = state.memory.epoch == Some(TARGET) || state.disk.epoch == Some(TARGET);
            if spec.is_target(node) && !spec.is_source(node) && !entered {
                state.memory.log = vec![None; state.memory.log.len()];
                state.memory.cut_committed = false;
                state.disk.log = vec![None; state.disk.log.len()];
                state.disk.generation += 1;
            }
        }
        Some(())
    }

    /// With [`Guard::CancelSettledByCut`] disabled, a cancel request stops the move at once.
    fn cancel_stops_move(&self, world: &World) -> bool {
        world.coordinator.cancelled && !self.spec.guarded(Guard::CancelSettledByCut)
    }

    fn restart(&self, world: &mut World, node: u8) -> Option<()> {
        let op_cut = self.spec.op_cut();
        let spec = self.spec;
        let state = world.node_mut(node);
        if state.up || state.retired {
            return None;
        }
        let mut memory = Memory::empty(spec);
        for (index, slot) in state.disk.log.iter().enumerate() {
            memory.log[index] = slot.map(|(header, body)| Entry {
                header,
                body,
                durable: true,
            });
        }
        memory.epoch = state.disk.epoch;
        memory.view = state.disk.view;
        memory.log_view = state.disk.log_view;
        memory.commit = state.disk.commit;
        memory.cut_committed = state.disk.cut_committed;
        memory.status = if memory.epoch.is_some() {
            Status::Recovering
        } else {
            Status::Learner
        };
        memory.rejoined = memory.epoch.is_some();
        self.note_cut(&mut memory, op_cut);
        state.memory = memory;
        state.up = true;
        state.life = state.life.checked_add(1)?;
        Some(())
    }

    fn lose_body(&self, world: &mut World, node: u8, op: u64) -> Option<()> {
        let target = world.node_mut(node);
        if target.disk.epoch != Some(TARGET) || target.memory.commit < self.spec.op_confirm() {
            return None;
        }
        let index = usize::try_from(op.checked_sub(1)?).ok()?;
        let (header, true) = target.disk.log[index]? else {
            return None;
        };
        let entry = target.memory.entry_mut(op)?;
        if entry.header != header || !entry.durable || !entry.body {
            return None;
        }
        entry.body = false;
        target.disk.log[index] = Some((header, false));
        target.disk.damaged_body = Some(op);
        world.budget.storage_losses -= 1;
        Some(())
    }

    fn lose_storage(&self, world: &mut World, node: u8) -> Option<()> {
        if world.budget.storage_losses == 0 {
            return None;
        }
        let spec = self.spec;
        let state = world.node_mut(node);
        if state.retired || state.disk.history == CopyHistory::Gone {
            return None;
        }
        let epoch = state.disk.epoch;
        let detected = spec.guarded(Guard::StorageLossDetected);
        let previous_generation = state.disk.generation;
        state.disk = Disk::empty(spec);
        state.disk.epoch = epoch;
        if epoch.is_some() && detected {
            state.disk.history = CopyHistory::Gone;
        }
        state.disk.generation = previous_generation
            .checked_add(1)
            .expect("bounded storage losses");
        if state.up {
            let write = state.memory.write.take();
            let mut memory = Memory::empty(spec);
            memory.epoch = epoch;
            memory.status = if epoch.is_some() {
                Status::Recovering
            } else {
                Status::Learner
            };
            memory.write = write;
            state.memory = memory;
            state.life = state.life.checked_add(1)?;
        }
        world.budget.storage_losses -= 1;
        Some(())
    }

    /// Drop messages no node can ever act on. Only sound while votes are bound
    /// to their configuration, since otherwise any node may read any message.
    fn prune(&self, world: &mut World) {
        if !self.spec.guarded(Guard::VotesBoundToConfiguration)
            || (world.budget.storage_losses > 0 && !self.spec.guarded(Guard::StorageLossDetected))
        {
            return;
        }
        let spec = self.spec;
        let table = self.table;
        let fault_possible = world.budget.crashes > 0 || world.budget.storage_losses > 0;
        let nodes = &world.nodes;
        // A detected disk loss can reset the durable view. The Gone fence keeps
        // that copy from voting until it binds a recovery view.
        let may_act = |id: u8, epoch: u8, view: u32| {
            let node = &nodes[usize::from(id)];
            if node.retired {
                return false;
            }
            match node.memory.epoch.or(node.disk.epoch) {
                Some(current) if current == epoch => {
                    let floor = if fault_possible {
                        node.disk.view
                    } else {
                        node.memory.view.max(node.disk.view)
                    };
                    floor <= view
                }
                Some(SOURCE) | None => epoch == TARGET && spec.is_target(id),
                Some(_) => false,
            }
        };
        let any = |predicate: &dyn Fn(u8, &Node) -> bool| {
            nodes
                .iter()
                .enumerate()
                .any(|(index, node)| predicate(u8::try_from(index).expect("node fits"), node))
        };
        let in_view = |node: &Node, epoch: u8, view: u32| {
            !fault_possible
                && node.up
                && node.memory.epoch == Some(epoch)
                && node.memory.view == view
        };
        world.network.retain(|message| match message {
            Message::Prepare {
                epoch,
                view,
                header,
            } => any(&|id, node| {
                may_act(id, *epoch, *view)
                    && !(in_view(node, *epoch, *view)
                        && node.memory.status == Status::Normal
                        && node.memory.head() >= table.op(*header))
            }),
            Message::PrepareOk {
                epoch,
                view,
                header,
                ..
            } => {
                let primary = spec.primary(*epoch, *view);
                let node = &nodes[usize::from(primary)];
                may_act(primary, *epoch, *view)
                    && !(in_view(node, *epoch, *view) && node.memory.commit >= table.op(*header))
            }
            Message::Commit {
                epoch,
                view,
                commit,
            } => any(&|id, node| {
                may_act(id, *epoch, *view)
                    && !(in_view(node, *epoch, *view)
                        && node.memory.status == Status::Normal
                        && node.memory.commit >= *commit)
            }),
            Message::StartView { epoch, view, .. } => any(&|id, node| {
                may_act(id, *epoch, *view)
                    && spec.primary(*epoch, *view) != id
                    && !(in_view(node, *epoch, *view)
                        && node.memory.status == Status::Normal
                        && node.memory.log_view == *view)
            }),
            Message::DoViewChange(vote) => any(&|id, _| may_act(id, vote.epoch, vote.view)),
            Message::Install { .. } | Message::Body { .. } => true,
            Message::Registration {
                to,
                from,
                challenge,
                ..
            } => nodes[usize::from(*to)].memory.challenges[usize::from(*from)] == Some(*challenge),
        });
    }
}

pub fn vote_slots(
    commit: u64,
    head: u64,
    entry: impl Fn(u64) -> Option<(HeaderId, bool)>,
) -> Vec<SuffixSlot> {
    (commit.max(1)..=head)
        .rev()
        .map(|op| {
            entry(op).map_or(SuffixSlot::Blank { nack: op > commit }, |(id, present)| {
                SuffixSlot::Header { id, present }
            })
        })
        .collect()
}

const fn is_empty_vote(vote: &Vote) -> bool {
    consensus::is_empty_vote(
        vote.untrusted,
        vote.scanned,
        vote.log_view,
        vote.op,
        vote.commit,
        vote.slots.is_empty(),
    )
}

pub fn holds(node: &Node, op: u64, header: HeaderId) -> bool {
    if node.retired {
        return false;
    }
    let on_disk = node.disk.entry(op) == Some((header, true));
    let in_memory = node.up
        && node
            .memory
            .entry(op)
            .is_some_and(|entry| entry.header == header && entry.body);
    on_disk || in_memory
}

fn gather_bodies(world: &World, node: u8, log: &[HeaderId]) -> Option<Vec<Entry>> {
    let own = &world.node(node).memory;
    log.iter()
        .enumerate()
        .map(|(index, header)| {
            let op = index as u64 + 1;
            match own.entry(op) {
                Some(entry) if entry.header == *header && entry.body => Some(*entry),
                _ => world
                    .nodes
                    .iter()
                    .any(|other| {
                        other.up
                            && !other.retired
                            && other
                                .memory
                                .entry(op)
                                .is_some_and(|entry| entry.header == *header && entry.body)
                    })
                    .then_some(Entry {
                        header: *header,
                        body: true,
                        durable: false,
                    }),
            }
        })
        .collect()
}

fn install_log(memory: &mut Memory, entries: &[Entry]) {
    for (index, slot) in memory.log.iter_mut().enumerate() {
        *slot = entries.get(index).copied();
    }
}

/// The disk adopts the in-memory `log_view` only once the log through the
/// head is durable, so a restart never pairs a newer `log_view` with an older
/// log.
fn settle_log_view(state: &mut Node) {
    let memory = &state.memory;
    let head = memory.head();
    let repaired = memory.status == Status::Normal
        && (1..=head).all(|op| {
            memory
                .entry(op)
                .is_some_and(|entry| entry.durable && entry.body)
        });
    let durable = (1..=head).all(|op| memory.entry(op).is_some_and(|entry| entry.durable));
    if repaired {
        state.disk.history = CopyHistory::Recorded;
        state.memory.recovering = false;
    }
    if durable {
        state.disk.log_view = state.memory.log_view;
        state.disk.commit = state.memory.commit.min(head);
        let keep = usize::try_from(head).expect("op fits");
        for slot in state.disk.log.iter_mut().skip(keep) {
            *slot = None;
        }
    }
}

fn issue_write(world: &mut World, node: u8) -> Option<()> {
    let state = world.node_mut(node);
    if state.memory.write.is_some() {
        return None;
    }
    let entries: Vec<(u64, HeaderId, bool)> = state
        .memory
        .log
        .iter()
        .enumerate()
        .filter_map(|(index, slot)| {
            let entry = slot.as_ref()?;
            (!entry.durable).then_some((index as u64 + 1, entry.header, entry.body))
        })
        .collect();
    if entries.is_empty() {
        return None;
    }
    state.memory.write = Some(Write {
        generation: state.disk.generation,
        entries,
    });
    Some(())
}

impl Model<'_> {
    fn complete_write(&self, world: &mut World, node: u8) -> Option<()> {
        let matches_only = self.spec.guarded(Guard::CompletionMatchesEntry);
        let state = world.node_mut(node);
        let write = state.memory.write.take()?;
        let same_generation = write.generation == state.disk.generation;
        for (op, header, body) in write.entries {
            let index = usize::try_from(op - 1).ok()?;
            if same_generation {
                state.disk.log[index] = Some((header, body));
                if body && state.disk.damaged_body == Some(op) {
                    state.disk.damaged_body = None;
                }
            }
            let current = state.memory.log[index].as_mut();
            if let Some(entry) = current {
                let exact = same_generation && entry.header == header && entry.body == body;
                if exact || !matches_only {
                    entry.durable = true;
                }
            }
        }
        settle_log_view(state);
        Some(())
    }
}

fn repair_body(world: &mut World, node: u8, op: u64) -> Option<()> {
    let entry = *world.node(node).memory.entry(op)?;
    if entry.body || world.node(node).memory.status == Status::Learner {
        return None;
    }
    let served = world.nodes.iter().enumerate().any(|(index, other)| {
        index != usize::from(node)
            && other.up
            && !other.retired
            && other
                .memory
                .entry(op)
                .is_some_and(|held| held.header == entry.header && held.body)
    });
    if !served {
        return None;
    }
    let target = world.node_mut(node).memory.entry_mut(op)?;
    target.body = true;
    target.durable = false;
    Some(())
}

fn crash(world: &mut World, node: u8, spec: &Spec) -> Option<()> {
    if world.budget.crashes == 0 {
        return None;
    }
    let state = world.node_mut(node);
    if !state.up {
        return None;
    }
    state.up = false;
    state.memory = Memory::empty(spec);
    world.budget.crashes -= 1;
    Some(())
}
