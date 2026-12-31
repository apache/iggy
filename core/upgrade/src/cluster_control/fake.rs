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

use crate::cluster_control::{
    ClusterControl, ControlError, ControlFailure, MemberRole, MemberView, MembersView,
    MembershipRevision, MutationView, NodeEvidence, NodeHealth, OperationId, OperationView,
    ReleaseState, RequestKey, ServerBlocker, StopVerdict,
};
use crate::ids::{
    BootIdentity, ClusterLifetime, Digest, DiskIncarnation, MetadataPosition, NodeSlot,
};
use crate::release::{ActivationLevel, ReleaseIdentity};
use crate::supervisor::{
    ExecutorError, ExecutorRefusal, KernelBoot, ProcessId, ProcessIdentity, ProcessState,
    SelectedExecutable, SlotExecutor, StartTicks, StopReport, boot_identity,
};
use async_trait::async_trait;
use iggy::prelude::ClusterOperationState;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;

/// One deterministic cluster and machine, shared by the fake control and executor.
#[derive(Debug, Clone)]
pub struct FakeWorld {
    state: Arc<Mutex<WorldState>>,
    crashed: Arc<Notify>,
}

/// A call the fake can fault or twist on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Call {
    Members,
    Evidence,
    Operation,
    Open,
    Cancel,
    Stop,
    Start,
}

/// What goes wrong in one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The effect happens and the reply is lost.
    LoseReply,
    /// The controller dies before the effect.
    CrashBefore,
    /// The controller dies after the effect, before the reply.
    CrashAfter,
    /// The call fails before any effect.
    Refuse,
    /// The call answers uncertain and the effect does not happen, so a later
    /// copy of the same request may still apply it.
    UncertainBefore,
}

/// A change of the world just before one call is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Twist {
    /// Another node becomes the metadata primary and needs two reads to settle.
    Reelect,
    /// The node becomes unreachable.
    Lose(NodeSlot),
    /// Something outside the controller starts the slot with the source build.
    ExternalRestart(NodeSlot),
    /// The slot reports another disk.
    SwapDisk(NodeSlot, DiskIncarnation),
    /// A release activation to this level completes.
    Activate(ActivationLevel),
}

/// Something the fake machine did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Stopped(NodeSlot, BootIdentity),
    Started(NodeSlot, Digest),
}

#[derive(Debug, Clone, Copy)]
pub enum GraceExpiry {
    Authorized,
    Revoked,
    NewBoot,
}

#[derive(Debug, Clone)]
pub struct WorldState {
    pub grace: Option<GraceExpiry>,
    pub dispatch_lock: Option<PathBuf>,
    pub nodes: BTreeMap<NodeSlot, FakeNode>,
    pub primary: NodeSlot,
    pub view: u32,
    pub revision: u64,
    pub applied: u64,
    pub operations: BTreeMap<u64, FakeOperation>,
    pub active: Option<u64>,
    pub partitions: Vec<crate::assessment::GroupEvidence>,
    pub blocker: Option<ServerBlocker>,
    pub unsafe_reads: u32,
    pub rejoin_reads: u32,
    pub start_exits: bool,
    pub drain_probes: u32,
    pub draining: Option<BootIdentity>,
    pub empty_occupant_reads: u32,
    pub uncertain_verifications: u32,
    pub members_error: Option<ControlError>,
    /// Refuses every maintenance request that has no operation yet.
    pub open_refusal: Option<ControlError>,
    pub foreign_holder: Option<NodeSlot>,
    pub events: Vec<Event>,
    pub most_down: usize,
    pub releases: BTreeMap<Digest, ReleaseIdentity>,
    pub source: Digest,
    pub release: ReleaseState,
    pub cancellation: Option<(Call, usize, PathBuf)>,
    faults: Vec<(Call, usize, Fault)>,
    twists: Vec<(Call, usize, Twist)>,
    calls: BTreeMap<Call, usize>,
    next_pid: u32,
}

#[derive(Debug, Clone)]
pub struct FakeNode {
    pub role: MemberRole,
    pub disk: DiskIncarnation,
    pub reported_disk: Option<DiskIncarnation>,
    pub process: Option<ProcessIdentity>,
    pub catching_up: u32,
    pub lost: bool,
    pub untrusted_log: i64,
    pub awaiting_load: i64,
    pub storage_recovering: i64,
}

impl FakeNode {
    const fn health(&self) -> NodeHealth {
        match (self.process.is_some() && !self.lost, self.catching_up) {
            (false, _) => NodeHealth::Unreachable,
            (true, 0) => NodeHealth::Ready,
            (true, _) => NodeHealth::Reachable,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct FakeOperation {
    pub request: RequestKey,
    pub slot: NodeSlot,
    pub state: ClusterOperationState,
    pub cancel_request: Option<RequestKey>,
}

const FAKE_KERNEL_BOOT: KernelBoot = KernelBoot(1);
const FAKE_CONFIGURATION: Digest = Digest([7; 32]);

impl FakeWorld {
    /// `voters` healthy voters in slots 1 to `voters`, all on `source`, slot 1 the primary.
    pub fn new(voters: u8, source: Digest, releases: BTreeMap<Digest, ReleaseIdentity>) -> Self {
        let mut state = WorldState {
            grace: None,
            dispatch_lock: None,
            nodes: BTreeMap::new(),
            primary: NodeSlot(1),
            view: 1,
            revision: 10,
            applied: 100,
            operations: BTreeMap::new(),
            active: None,
            partitions: vec![],
            blocker: None,
            unsafe_reads: 0,
            rejoin_reads: 2,
            start_exits: false,
            drain_probes: 0,
            draining: None,
            empty_occupant_reads: 0,
            uncertain_verifications: 0,
            members_error: None,
            open_refusal: None,
            foreign_holder: None,
            events: Vec::new(),
            most_down: 0,
            releases,
            source,
            release: ReleaseState {
                activation_level: ActivationLevel(1),
                pending_activation: None,
                replica_auth: false,
            },
            cancellation: None,
            faults: Vec::new(),
            twists: Vec::new(),
            calls: BTreeMap::new(),
            next_pid: 1000,
        };
        for slot in (1..=voters).map(NodeSlot) {
            let process = state.spawn(slot, source);
            let _: Option<FakeNode> = state.nodes.insert(
                slot,
                FakeNode {
                    role: MemberRole::Voter,
                    disk: DiskIncarnation(u128::from(slot.0) + 500),
                    reported_disk: None,
                    process: Some(process),
                    catching_up: 0,
                    lost: false,
                    untrusted_log: 0,
                    awaiting_load: 0,
                    storage_recovering: 0,
                },
            );
        }
        Self {
            state: Arc::new(Mutex::new(state)),
            crashed: Arc::new(Notify::new()),
        }
    }

    /// # Panics
    /// Panics if a failed fixture poisoned the simulation state.
    pub fn state(&self) -> MutexGuard<'_, WorldState> {
        self.state.lock().expect("the fake world lock")
    }

    /// A copy of the world now, so no lock outlives the statement.
    #[must_use]
    pub fn snapshot(&self) -> WorldState {
        self.state().clone()
    }

    pub fn fault(&self, call: Call, nth: usize, fault: Fault) {
        self.state().faults.push((call, nth, fault));
    }

    pub fn fault_next(&self, call: Call, fault: Fault) {
        let mut state = self.state();
        let next = state.calls.get(&call).copied().unwrap_or_default() + 1;
        state.faults.push((call, next, fault));
    }

    #[must_use]
    pub fn call_count(&self, call: Call) -> usize {
        self.state().calls.get(&call).copied().unwrap_or_default()
    }

    pub fn twist(&self, call: Call, nth: usize, twist: Twist) {
        self.state().twists.push((call, nth, twist));
    }

    pub fn twist_next(&self, call: Call, twist: Twist) {
        let mut state = self.state();
        let next = state.calls.get(&call).copied().unwrap_or_default() + 1;
        state.twists.push((call, next, twist));
    }

    /// Change the world now.
    pub fn apply(&self, twist: Twist) {
        self.state().apply(twist);
    }

    /// Resolves once a crash fault fired.
    pub async fn crashed(&self) {
        self.crashed.notified().await;
    }

    /// Count the call, apply its twists and take its fault, if any.
    fn enter(&self, call: Call) -> Option<Fault> {
        let mut state = self.state();
        let count = state.calls.entry(call).or_insert(0);
        *count += 1;
        let nth = *count;
        if let Some((when, at, marker)) = &state.cancellation
            && (*when, *at) == (call, nth)
        {
            fs::write(marker, b"cancel").expect("cancel marker");
        }
        let twists: Vec<Twist> = state
            .twists
            .iter()
            .filter(|(twisted, at, _)| *twisted == call && *at == nth)
            .map(|(_, _, twist)| *twist)
            .collect();
        for twist in twists {
            state.apply(twist);
        }
        let index = state
            .faults
            .iter()
            .position(|(faulted, at, _)| *faulted == call && *at == nth)?;
        Some(state.faults.remove(index).2)
    }

    async fn crash(&self) -> ! {
        self.crashed.notify_one();
        loop {
            std::future::pending::<()>().await;
        }
    }
}

impl WorldState {
    fn spawn(&mut self, slot: NodeSlot, executable: Digest) -> ProcessIdentity {
        self.next_pid += 1;
        let pid = ProcessId(self.next_pid);
        ProcessIdentity {
            slot,
            pid,
            start: StartTicks(u64::from(pid.0)),
            kernel_boot: FAKE_KERNEL_BOOT,
            boot: boot_identity(FAKE_KERNEL_BOOT, pid, StartTicks(u64::from(pid.0))),
            executable,
            configuration: FAKE_CONFIGURATION,
        }
    }

    fn apply(&mut self, twist: Twist) {
        match twist {
            Twist::Reelect => self.reelect(),
            Twist::Lose(slot) => {
                if let Some(node) = self.nodes.get_mut(&slot) {
                    node.lost = true;
                }
                if slot == self.primary {
                    self.reelect();
                }
            }
            Twist::ExternalRestart(slot) => {
                let source = self.source;
                let process = self.spawn(slot, source);
                if let Some(node) = self.nodes.get_mut(&slot) {
                    node.process = Some(process);
                }
            }
            Twist::SwapDisk(slot, disk) => {
                if let Some(node) = self.nodes.get_mut(&slot) {
                    node.reported_disk = Some(disk);
                }
            }
            Twist::Activate(level) => {
                self.release.activation_level = level;
                self.release.pending_activation = None;
            }
        }
    }

    fn reelect(&mut self) {
        let current = self.primary;
        if let Some(next) = self
            .nodes
            .iter()
            .filter(|(slot, node)| **slot != current && node.process.is_some() && !node.lost)
            .map(|(slot, _)| *slot)
            .next()
        {
            self.primary = next;
            self.view += 1;
            self.unsafe_reads = 2;
        }
    }

    fn ready(&self, slot: NodeSlot) -> bool {
        self.nodes
            .get(&slot)
            .is_some_and(|node| node.process.is_some() && !node.lost && node.catching_up == 0)
    }

    fn view_of(&mut self, operation: u64) -> Option<OperationView> {
        let found = *self.operations.get(&operation)?;
        let others_ready = self
            .nodes
            .keys()
            .filter(|slot| **slot != found.slot)
            .all(|slot| self.ready(*slot));
        let settled = self.unsafe_reads == 0;
        self.unsafe_reads = self.unsafe_reads.saturating_sub(1);
        let running = self
            .nodes
            .get(&found.slot)
            .is_some_and(|node| node.process.is_some());
        Some(OperationView {
            operation: OperationId(operation),
            request: found.request,
            maintenance: true,
            slot: found.slot,
            state: found.state,
            revision: MembershipRevision(self.revision),
            observer: self.primary,
            primary: true,
            metadata_view: self.view,
            blocker: self.blocker,
            stop: running.then_some(StopVerdict::Assessed {
                slot: found.slot,
                safe: others_ready && settled && self.blocker.is_none(),
                primaries: 0,
                revision: MembershipRevision(self.revision),
            }),
        })
    }

    fn view_by_request(&mut self, request: RequestKey) -> Option<OperationView> {
        let found = self
            .operations
            .iter()
            .find(|(_, operation)| operation.request == request)
            .map(|(id, _)| *id)?;
        self.view_of(found)
    }

    fn primary_reachable(&self) -> bool {
        self.ready(self.primary)
    }
}

#[async_trait]
impl ClusterControl for FakeWorld {
    async fn partition_groups(
        &self,
        _members: &MembersView,
    ) -> Result<Vec<crate::assessment::GroupEvidence>, ControlError> {
        Ok(self.state().partitions.clone())
    }
    async fn release_state(&self, _members: &MembersView) -> Result<ReleaseState, ControlError> {
        Ok(self.state().release)
    }

    async fn lifetime(&self) -> Result<ClusterLifetime, ControlError> {
        Ok(ClusterLifetime(7))
    }

    async fn members(&self) -> Result<MembersView, ControlError> {
        let fault = self.enter(Call::Members);
        match fault {
            Some(Fault::CrashBefore) => self.crash().await,
            Some(Fault::Refuse) => {
                return Err(ControlError::NoPrimary(ControlFailure::Unavailable(
                    self.state().primary,
                )));
            }
            Some(Fault::UncertainBefore) => {
                return Err(ControlError::Uncertain(ControlFailure::Timeout));
            }
            Some(Fault::LoseReply | Fault::CrashAfter) | None => {}
        }
        let view = {
            let mut state = self.state();
            if let Some(error) = &state.members_error {
                return Err(error.clone());
            }
            if !state.primary_reachable() {
                return Err(ControlError::NoPrimary(ControlFailure::Unavailable(
                    state.primary,
                )));
            }
            let members = state
                .nodes
                .iter()
                .map(|(slot, node)| MemberView {
                    slot: *slot,
                    role: node.role,
                    disk: node.reported_disk.unwrap_or(node.disk),
                    health: node.health(),
                    rack: None,
                })
                .collect();
            for node in state.nodes.values_mut() {
                if node.process.is_some() && !node.lost {
                    node.catching_up = node.catching_up.saturating_sub(1);
                }
            }
            MembersView {
                configuration_epoch: 1,
                revision: MembershipRevision(state.revision),
                observer: state.primary,
                primary: true,
                metadata_view: state.view,
                active_operation: state.active.map(OperationId),
                members,
            }
        };
        match fault {
            Some(Fault::CrashAfter) => self.crash().await,
            Some(Fault::LoseReply) => Err(ControlError::Uncertain(ControlFailure::Timeout)),
            Some(Fault::CrashBefore | Fault::Refuse | Fault::UncertainBefore) | None => Ok(view),
        }
    }

    async fn operation(&self, operation: OperationId) -> Result<OperationView, ControlError> {
        if self.enter(Call::Operation) == Some(Fault::Refuse) {
            return Err(ControlError::OperationNotFound);
        }
        let mut state = self.state();
        if !state.primary_reachable() {
            return Err(ControlError::NoPrimary(ControlFailure::Unavailable(
                state.primary,
            )));
        }
        state
            .view_of(operation.0)
            .ok_or(ControlError::OperationNotFound)
    }

    async fn operation_by_request(
        &self,
        request: RequestKey,
    ) -> Result<Option<OperationView>, ControlError> {
        Ok(self.state().view_by_request(request))
    }

    async fn open_maintenance(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        slot: NodeSlot,
    ) -> Result<MutationView, ControlError> {
        let fault = self.enter(Call::Open);
        match fault {
            Some(Fault::CrashBefore) => self.crash().await,
            Some(Fault::Refuse) => {
                return Err(ControlError::Refused(ControlFailure::MissingUid));
            }
            Some(Fault::UncertainBefore) => {
                return Err(ControlError::Uncertain(ControlFailure::Timeout));
            }
            Some(Fault::LoseReply | Fault::CrashAfter) | None => {}
        }
        let mutation = {
            let mut state = self.state();
            if let Some((id, existing)) = state
                .operations
                .iter()
                .find(|(_, operation)| operation.request == request)
            {
                if existing.slot != slot {
                    return Err(ControlError::RequestMismatch);
                }
                MutationView {
                    operation: OperationId(*id),
                    revision: MembershipRevision(state.revision),
                    existing: true,
                }
            } else {
                if let Some(error) = &state.open_refusal {
                    return Err(error.clone());
                }
                if revision.0 != state.revision {
                    return Err(ControlError::RevisionChanged);
                }
                if state.active.is_some() {
                    return Err(ControlError::OperationActive);
                }
                let id = u64::try_from(state.operations.len()).expect("few operations") + 1;
                let _: Option<FakeOperation> = state.operations.insert(
                    id,
                    FakeOperation {
                        request,
                        slot,
                        state: ClusterOperationState::InProgress,
                        cancel_request: None,
                    },
                );
                state.active = Some(id);
                state.revision += 1;
                state.applied += 1;
                MutationView {
                    operation: OperationId(id),
                    revision: MembershipRevision(state.revision),
                    existing: false,
                }
            }
        };
        match fault {
            Some(Fault::CrashAfter) => self.crash().await,
            Some(Fault::LoseReply) => Err(ControlError::Uncertain(ControlFailure::Timeout)),
            Some(Fault::CrashBefore | Fault::Refuse | Fault::UncertainBefore) | None => {
                Ok(mutation)
            }
        }
    }

    async fn cancel_operation(
        &self,
        request: RequestKey,
        revision: MembershipRevision,
        operation: OperationId,
    ) -> Result<MutationView, ControlError> {
        let fault = self.enter(Call::Cancel);
        match fault {
            Some(Fault::CrashBefore) => self.crash().await,
            Some(Fault::Refuse) => {
                return Err(ControlError::Refused(ControlFailure::MissingUid));
            }
            Some(Fault::UncertainBefore) => {
                return Err(ControlError::Uncertain(ControlFailure::Timeout));
            }
            Some(Fault::LoseReply | Fault::CrashAfter) | None => {}
        }
        let mutation = {
            let mut state = self.state();
            let current_revision = state.revision;
            let found = state
                .operations
                .get_mut(&operation.0)
                .ok_or(ControlError::OperationNotFound)?;
            if found.cancel_request == Some(request) {
                MutationView {
                    operation,
                    revision: MembershipRevision(current_revision),
                    existing: true,
                }
            } else {
                if revision.0 != current_revision {
                    return Err(ControlError::RevisionChanged);
                }
                found.state = ClusterOperationState::Cancelled;
                found.cancel_request = Some(request);
                state.active = None;
                state.revision += 1;
                state.applied += 1;
                MutationView {
                    operation,
                    revision: MembershipRevision(state.revision),
                    existing: false,
                }
            }
        };
        match fault {
            Some(Fault::CrashAfter) => self.crash().await,
            Some(Fault::LoseReply) => Err(ControlError::Uncertain(ControlFailure::Timeout)),
            Some(Fault::CrashBefore | Fault::Refuse | Fault::UncertainBefore) | None => {
                Ok(mutation)
            }
        }
    }

    async fn process_id(&self, slot: NodeSlot) -> Result<u32, ControlError> {
        let state = self.state();
        let process = state
            .nodes
            .get(&slot)
            .and_then(|node| node.process)
            .filter(|process| state.draining != Some(process.boot))
            .ok_or(ControlError::Evidence(ControlFailure::Unavailable(slot)))?;
        drop(state);
        Ok(process.pid.0)
    }

    async fn node_evidence(&self, slot: NodeSlot) -> Result<NodeEvidence, ControlError> {
        let _fault = self.enter(Call::Evidence);
        let state = self.state();
        let node = state
            .nodes
            .get(&slot)
            .filter(|node| !node.lost)
            .ok_or(ControlError::Evidence(ControlFailure::Unavailable(slot)))?;
        let process = node
            .process
            .ok_or(ControlError::Evidence(ControlFailure::Unavailable(slot)))?;
        let behind = u64::from(node.catching_up > 0);
        Ok(NodeEvidence {
            process_id: process.pid.0,
            applied: MetadataPosition(state.applied - behind),
            awaiting_load: node.awaiting_load + i64::from(node.catching_up > 0),
            storage_recovering: node.storage_recovering,
            untrusted_log: node.untrusted_log,
        })
    }
}

#[async_trait]
impl SlotExecutor for FakeWorld {
    fn lock_dispatch(&self, _slot: NodeSlot) -> Result<Option<fs::File>, ExecutorError> {
        let Some(path) = self.state().dispatch_lock.clone() else {
            return Ok(None);
        };
        let file =
            fs::File::open(path).map_err(|error| ExecutorError::Uncertain(error.to_string()))?;
        file.try_lock()
            .map_err(|error| ExecutorError::Uncertain(error.to_string()))?;
        Ok(Some(file))
    }
    async fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, ExecutorError> {
        let mut state = self.state();
        if state.draining == Some(recorded.boot) {
            state.drain_probes = state.drain_probes.saturating_sub(1);
            if state.drain_probes == 0 {
                state.draining = None;
                state
                    .nodes
                    .get_mut(&recorded.slot)
                    .expect("draining slot")
                    .process = None;
            }
        }
        let running = state
            .nodes
            .get(&recorded.slot)
            .and_then(|node| node.process)
            .is_some_and(|process| process.boot == recorded.boot);
        Ok(if running {
            ProcessState::Running
        } else {
            ProcessState::Exited
        })
    }

    async fn begin_stop(
        &mut self,
        recorded: &ProcessIdentity,
    ) -> Result<Option<StopReport>, ExecutorError> {
        let expiry = self.state().grace.take();
        match expiry {
            None => return self.stop(recorded).await.map(Some),
            Some(GraceExpiry::Authorized) => {}
            Some(GraceExpiry::Revoked) => self.state().active = None,
            Some(GraceExpiry::NewBoot) => self.apply(Twist::ExternalRestart(recorded.slot)),
        }
        Ok(None)
    }

    async fn escalate(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        let _stopped = self.stop(recorded).await?;
        Ok(StopReport { forced: true })
    }

    async fn stop(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        let fault = self.enter(Call::Stop);
        match fault {
            Some(Fault::CrashBefore) => self.crash().await,
            Some(Fault::Refuse) => {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::Unavailable,
                    detail: "the fake refuses".to_owned(),
                });
            }
            Some(Fault::UncertainBefore) => {
                return Err(ExecutorError::Uncertain("the fake is uncertain".to_owned()));
            }
            Some(Fault::LoseReply | Fault::CrashAfter) | None => {}
        }
        {
            let mut state = self.state();
            let matches = state
                .nodes
                .get(&recorded.slot)
                .and_then(|node| node.process)
                .is_some_and(|process| process.boot == recorded.boot);
            if matches {
                let primary = state.primary == recorded.slot;
                if state.drain_probes > 0 {
                    state.draining = Some(recorded.boot);
                } else if let Some(node) = state.nodes.get_mut(&recorded.slot) {
                    node.process = None;
                }
                state
                    .events
                    .push(Event::Stopped(recorded.slot, recorded.boot));
                let down = state
                    .nodes
                    .values()
                    .filter(|node| node.role == MemberRole::Voter && node.process.is_none())
                    .count();
                state.most_down = state.most_down.max(down);
                if primary {
                    state.reelect();
                }
            }
        }
        match fault {
            Some(Fault::CrashAfter) => self.crash().await,
            Some(Fault::LoseReply) => Err(ExecutorError::Uncertain(
                "the fake lost the reply".to_owned(),
            )),
            Some(Fault::CrashBefore | Fault::Refuse | Fault::UncertainBefore) | None => {
                Ok(StopReport { forced: false })
            }
        }
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        let mut state = self.state();
        if state.empty_occupant_reads > 0 {
            state.empty_occupant_reads -= 1;
            return Ok(Vec::new());
        }
        if state.foreign_holder == Some(slot) {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::ForeignOccupant,
                detail: "process 987 (tail)".into(),
            });
        }
        Ok(state
            .nodes
            .get(&slot)
            .and_then(|node| node.process)
            .into_iter()
            .collect())
    }

    async fn verify_disk(
        &self,
        slot: NodeSlot,
        disk: DiskIncarnation,
    ) -> Result<(), ExecutorError> {
        if self.state().nodes[&slot].disk != disk {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::WrongDisk,
                detail: "wrong disk".into(),
            });
        }
        Ok(())
    }

    async fn verify_launch(
        &self,
        _slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
    ) -> Result<(), ExecutorError> {
        if self.state().releases.get(&selected.digest) != Some(&selected.identity)
            || configuration != FAKE_CONFIGURATION
        {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::ExecutableChanged,
                detail: "the fake launch changed".to_owned(),
            });
        }
        Ok(())
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
        disk: DiskIncarnation,
    ) -> Result<ProcessIdentity, ExecutorError> {
        assert_eq!(configuration, FAKE_CONFIGURATION);
        self.verify_disk(slot, disk).await?;
        let fault = self.enter(Call::Start);
        match fault {
            Some(Fault::CrashBefore) => self.crash().await,
            Some(Fault::Refuse) => {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::StartFailed,
                    detail: "the fake target does not start".to_owned(),
                });
            }
            Some(Fault::UncertainBefore) => {
                return Err(ExecutorError::Uncertain("the fake is uncertain".to_owned()));
            }
            Some(Fault::LoseReply | Fault::CrashAfter) | None => {}
        }
        let process = {
            let mut state = self.state();
            if state
                .nodes
                .get(&slot)
                .is_some_and(|node| node.process.is_some())
            {
                return Err(ExecutorError::Refused {
                    kind: ExecutorRefusal::VolumeHeld,
                    detail: format!("{slot} is occupied"),
                });
            }
            let process = state.spawn(slot, selected.digest);
            let rejoin_reads = state.rejoin_reads;
            let exits = state.start_exits;
            if let Some(node) = state.nodes.get_mut(&slot) {
                node.process = (!exits).then_some(process);
                node.catching_up = rejoin_reads;
            }
            state.events.push(Event::Started(slot, selected.digest));
            process
        };
        match fault {
            Some(Fault::CrashAfter) => self.crash().await,
            Some(Fault::LoseReply) => Err(ExecutorError::Uncertain(
                "the fake lost the reply".to_owned(),
            )),
            Some(Fault::CrashBefore | Fault::Refuse | Fault::UncertainBefore) | None => Ok(process),
        }
    }

    async fn verify_started(
        &self,
        process: &ProcessIdentity,
        disk: DiskIncarnation,
    ) -> Result<(), ExecutorError> {
        let mut state = self.state();
        if state.uncertain_verifications > 0 {
            state.uncertain_verifications -= 1;
            return Err(ExecutorError::Uncertain("lease unavailable".into()));
        }
        if state.nodes[&process.slot].disk != disk {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::WrongDisk,
                detail: "wrong disk".into(),
            });
        }
        if !state
            .events
            .iter()
            .any(|event| matches!(event, Event::Started(slot, _) if *slot == process.slot))
        {
            return Err(ExecutorError::Refused {
                kind: ExecutorRefusal::IdentityMismatch,
                detail: "no lease".into(),
            });
        }
        drop(state);
        Ok(())
    }

    async fn release_of(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<Option<ReleaseIdentity>, ExecutorError> {
        Ok(self.state().releases.get(&process.executable).cloned())
    }
}
