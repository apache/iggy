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

//! A voter restarted outside the roll. The journal names a process that is
//! gone and the slot runs one the plan never recorded, so the plan can neither
//! stop it nor start the target over it. Only a cancel, which adopts a
//! restored source while it closes a window, or a new plan can continue.

use super::{
    ClusterControl, ExecutorError, Gate, IntendedEffect, MembersView, NodeHealth, NodeSlot,
    PlanState, ProcessIdentity, ProcessState, RecoveryCause, RecoveryChoice, RollingController,
    RollingError, RollingPlan, SlotExecutor, StepIntent, StepOutcome, WithheldReason,
    closing_roster_gate, closing_unready_voter, current_process, disk_gate, pids,
};
use crate::journal::StepState;
use tokio::time::Instant;

impl<C: ClusterControl, E: SlotExecutor> RollingController<C, E> {
    /// Check the planned process of `slot` before its window opens, so a slot
    /// replaced outside the roll halts with no window open.
    pub(super) async fn planned_process_gate(
        &mut self,
        plan: &PlanState<RollingPlan>,
        slot: NodeSlot,
    ) -> Result<Option<Gate>, RollingError> {
        let process = current_process(plan, slot)?;
        match self.executor.probe(&process).await {
            Ok(ProcessState::Exited) => {}
            Err(ExecutorError::Uncertain(detail)) => return Ok(Some(Gate::Wait(detail))),
            // On a refusal the stop probes again and halts with its cause.
            Ok(ProcessState::Running) | Err(ExecutorError::Refused { .. }) => return Ok(None),
        }
        Ok(Some(match self.executor.occupants(slot).await {
            Ok(occupants) if occupants.is_empty() => {
                Gate::Wait(format!("process {} of {slot} exited", process.pid.0))
            }
            Ok(occupants) => Gate::Halt(
                RecoveryCause::ForeignOccupant,
                RecoveryChoice::CancelThenReassess,
                replaced(&process, &occupants),
            ),
            Err(error) => Gate::Wait(error.to_string()),
        }))
    }

    /// Settle a stop whose planned process already exited. While `prepared`,
    /// this step never signalled it, so a cancel withholds the stop and a
    /// process started outside the roll keeps it from being recorded.
    pub(super) async fn settle_exit(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
        prepared: bool,
        deadline: Instant,
    ) -> Result<(), RollingError> {
        if prepared && self.take_cancel_marker()? {
            return self.withhold(
                intent,
                WithheldReason::Cancelled,
                "cancelled before stop dispatch was authorized",
            );
        }
        if prepared
            && self
                .withhold_replaced_stop(intent, process, deadline)
                .await?
        {
            return Ok(());
        }
        self.stopped(intent, None)
    }

    /// Withhold a stop whose process exited before this step signalled it
    /// while another process holds the slot. Recording it stopped would send
    /// the slot to a start that refuses the replacement on every resume.
    /// Returns whether the step settled or halted.
    async fn withhold_replaced_stop(
        &mut self,
        intent: &StepIntent,
        process: &ProcessIdentity,
        deadline: Instant,
    ) -> Result<bool, RollingError> {
        let slot = process.slot;
        let occupants = loop {
            match self.executor.occupants(slot).await {
                Ok(occupants) => break occupants,
                Err(ExecutorError::Uncertain(_)) if Instant::now() < deadline => {
                    self.pause().await;
                }
                Err(error) => {
                    self.supervisor_halt(slot, &error)?;
                    return Ok(true);
                }
            }
        };
        if occupants.is_empty() {
            return Ok(false);
        }
        let detail = replaced(process, &occupants);
        self.withhold(intent, WithheldReason::ForeignOccupant, &detail)?;
        self.halt(
            Some(slot),
            RecoveryCause::ForeignOccupant,
            RecoveryChoice::CancelThenReassess,
            detail,
        )?;
        Ok(true)
    }
}

impl<C: ClusterControl, E: SlotExecutor> RollingController<C, E> {
    /// The members once the source restored on `slot` is ready on the
    /// metadata primary, or `None` after a halt. Closing its window ends the
    /// protection of the restored slot, so every other current voter must be
    /// ready first, as for a restart.
    pub(super) async fn restored_members(
        &mut self,
        plan: &PlanState<RollingPlan>,
        slot: NodeSlot,
    ) -> Result<Option<MembersView>, RollingError> {
        let deadline = Instant::now() + self.policy.rejoin_budget;
        loop {
            let Some(members) = self.verification_members(deadline, Some(slot)).await? else {
                return Ok(None);
            };
            if let Some(Gate::Halt(cause, choice, detail)) =
                closing_roster_gate(plan, &members).or_else(|| disk_gate(plan, &members, slot))
            {
                self.halt(Some(slot), cause, choice, detail)?;
                return Ok(None);
            }
            let ready = members.primary
                && members
                    .member(slot)
                    .is_some_and(|member| member.health == NodeHealth::Ready);
            let lost = closing_unready_voter(plan, &members, Some(slot));
            if ready && lost.is_none() {
                return Ok(Some(members));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                let (subject, cause, detail) = match lost {
                    Some(lost) if ready => (
                        lost,
                        RecoveryCause::AnotherNodeLost,
                        format!(
                            "{lost} is not ready, so the window of the restored source on {slot} stays open"
                        ),
                    ),
                    _ => (
                        slot,
                        RecoveryCause::NodeDidNotReturn,
                        format!("restored source on {slot} did not become ready"),
                    ),
                };
                self.halt(
                    Some(subject),
                    cause,
                    RecoveryChoice::RestoreNodeThenResume,
                    detail,
                )?;
                return Ok(None);
            }
            tokio::time::sleep(self.policy.poll_interval.min(remaining)).await;
        }
    }
}

/// Whether the supervisor never signalled the boot that `step` recorded as
/// stopped. Only a stop found already exited, before any stop gate, is
/// recorded without a gate revision, and an exited boot never runs again.
pub(super) fn unsignalled_stop(step: &StepState) -> bool {
    step.intent.effect == IntendedEffect::StopProcess
        && step.intent.expected.revision.is_none()
        && matches!(
            step.outcome,
            Some(StepOutcome::Stopped { forced: None, .. })
        )
}

fn replaced(process: &ProcessIdentity, occupants: &[ProcessIdentity]) -> String {
    format!(
        "processes {:?} replaced planned process {} of {} outside the roll",
        pids(occupants),
        process.pid.0,
        process.slot
    )
}
