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

use super::{
    ClusterControl, ClusterOperationState, ControlError, ControlFailure, Digest, DiskIncarnation,
    MemberRole, MembersView, NodeHealth, NodeSlot, OperationId, ProcessState, RequestKey,
    RollingController, RollingError, SlotExecutor, Supervision,
};
use crate::cluster_control::OperationView;
use crate::ids::{BootIdentity, ClusterLifetime};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Maintenance {
    operation: OperationId,
    owner: RequestKey,
    slot: NodeSlot,
    disk: DiskIncarnation,
    revision: u64,
    boot: BootIdentity,
    lifetime: ClusterLifetime,
}

impl Maintenance {
    pub(super) fn observe(
        members: &MembersView,
        view: &OperationView,
        boot: BootIdentity,
        lifetime: ClusterLifetime,
    ) -> Option<Self> {
        let member = members.member(view.slot)?;
        (members.primary
            && view.primary
            && members.observer == view.observer
            && members.metadata_view == view.metadata_view
            && view.maintenance
            && members.active_operation == Some(view.operation)
            && members.revision == view.revision
            && view.state == ClusterOperationState::InProgress
            && member.role == MemberRole::Voter
            && member.disk.0 != 0)
            .then_some(Self {
                operation: view.operation,
                owner: view.request,
                slot: view.slot,
                disk: member.disk,
                revision: view.revision.0,
                boot,
                lifetime,
            })
    }

    pub(super) fn fingerprint(self) -> Digest {
        let mut bytes = Vec::with_capacity(81);
        bytes.extend_from_slice(&self.operation.0.to_le_bytes());
        bytes.extend_from_slice(&self.owner.0.to_le_bytes());
        bytes.push(self.slot.0);
        bytes.extend_from_slice(&self.disk.0.to_le_bytes());
        bytes.extend_from_slice(&self.revision.to_le_bytes());
        bytes.extend_from_slice(&self.boot.0.to_le_bytes());
        bytes.extend_from_slice(&self.lifetime.0.to_le_bytes());
        Digest::of(&bytes)
    }
}

impl fmt::Display for Maintenance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} on {}, disk {:032x}, revision {}, owner {}, recovery fingerprint {}",
            self.operation,
            self.slot,
            self.disk.0,
            self.revision,
            self.owner,
            self.fingerprint()
        )
    }
}

impl<C: ClusterControl, E: SlotExecutor> RollingController<C, E> {
    /// Close the exact orphan window reported at assessment under exclusive local control.
    ///
    /// # Errors
    /// Refuses a running plan, missing authority, changed slot or stale observation.
    pub async fn close_orphan(&mut self, expected: &str) -> Result<OperationId, RollingError> {
        if self.supervision != Supervision::ExclusiveLocal {
            return Err(RollingError::SupervisionRequired {
                actual: self.supervision,
            });
        }
        if let Some(plan) = self.journal.state().open_plan() {
            return Err(RollingError::PlanOpen(plan.generation));
        }
        let members = self.cluster.members().await?;
        let id = members
            .active_operation
            .ok_or(ControlError::OperationNotFound)?;
        let view = self.cluster.operation(id).await?;
        let slot = view.slot;
        let unavailable = || ControlError::Evidence(ControlFailure::Unavailable(slot));
        let _authority = self.executor.lock_dispatch(slot)?.ok_or_else(unavailable)?;
        let occupants = self.executor.occupants(slot).await?;
        let [process] = occupants.as_slice() else {
            return Err(unavailable().into());
        };
        let lifetime = self.cluster.lifetime().await?;
        let observed = Maintenance::observe(&members, &view, process.boot, lifetime)
            .ok_or(ControlError::RevisionChanged)?;
        let actual = observed.fingerprint();
        if actual.to_string() != expected {
            return Err(RollingError::OrphanFingerprintMismatch {
                expected: expected.to_owned(),
                actual,
            });
        }
        if let Some(entry) = members.members.iter().find(|entry| {
            entry.role == MemberRole::Voter
                && (entry.health == NodeHealth::Unreachable || entry.health == NodeHealth::Unknown)
        }) {
            return Err(RollingError::VoterUnavailable {
                slot: entry.slot,
                health: entry.health,
            });
        }
        self.executor.verify_disk(slot, observed.disk).await?;
        self.executor.check_lease(process).await?;
        let floor = self.cluster.applied_position(members.observer).await?;
        let evidence = self
            .cluster
            .rejoin_evidence(slot, floor, process.pid.0)
            .await?;
        if !evidence.partitions_settled()
            || evidence.process_id != process.pid.0
            || evidence.applied < floor
            || self.executor.probe(process).await? != ProcessState::Running
        {
            return Err(unavailable().into());
        }
        let current = self.cluster.members().await?;
        let window = self.cluster.operation(id).await?;
        if Maintenance::observe(
            &current,
            &window,
            process.boot,
            self.cluster.lifetime().await?,
        ) != Some(observed)
        {
            return Err(ControlError::RevisionChanged.into());
        }
        let request = RequestKey::generate()?;
        let result = self
            .cluster
            .cancel_operation(request, current.revision, id)
            .await;
        let closed = self.cluster.operation(id).await?;
        if closed.operation != id
            || closed.slot != slot
            || !closed.maintenance
            || closed.request != observed.owner
            || closed.state != ClusterOperationState::Cancelled
        {
            let _reply = result?;
            return Err(ControlError::OperationActive.into());
        }
        Ok(id)
    }
}
