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
    ClusterControl, ControlError, ExpectedPrior, IntendedEffect, MembershipRevision, OperationId,
    Phase, PlanState, RecoveryCause, RecoveryChoice, RollingController, RollingError, RollingPlan,
    SlotExecutor, StepIntent, StepOutcome, StepTarget, WithheldReason, slot_progress,
};
use iggy::prelude::ClusterOperationState;
use tokio::time::Instant;

/// Whether `plan` may hold a maintenance window open.
///
/// A recorded window that did not close yet counts, and so does an open whose
/// outcome is still unknown. Without one, a resume applies a cancellation with
/// no recovery action first.
#[must_use]
pub fn holds_window(plan: &PlanState<RollingPlan>) -> bool {
    plan.outstanding()
        .is_some_and(|intent| intent.effect == IntendedEffect::OpenMaintenance)
        || plan.plan.order.iter().any(|slot| {
            !matches!(
                slot_progress(plan, *slot).phase,
                Phase::Untouched | Phase::Closed
            )
        })
}

/// The classification of one open dispatch: either the step reached a terminal
/// outcome, or the loop retries with this failure detail.
enum OpenProgress {
    Settled,
    Retry(String),
}

impl<C: ClusterControl, E: SlotExecutor> RollingController<C, E> {
    pub(super) async fn settle_open(
        &mut self,
        intent: &StepIntent,
        reconcile: bool,
    ) -> Result<(), RollingError> {
        let slot = intent.target.slot;
        let revision = intent
            .expected
            .revision
            .ok_or(RollingError::IncompleteStep("an open names its revision"))?;
        let deadline = Instant::now() + self.policy.request_budget;
        // A reconciled open was dispatched once already and its outcome is
        // unknown, so a later copy of the same request may still open the
        // window. An uncertain dispatch in this call reaches the same state.
        // While uncertain, a refusal does not prove the earlier copy was
        // refused with this request and revision, so it is never recorded as a
        // final withheld outcome; the window is read back until it appears or
        // the budget runs out.
        let mut uncertain = reconcile;
        loop {
            let cancelled = self.take_cancel_marker()?;
            let failure = match self.cluster.operation_by_request(intent.request).await {
                Ok(Some(view))
                    if view.maintenance
                        && view.slot == slot
                        && view.state == ClusterOperationState::Cancelled =>
                {
                    // Recording this window as opened would send the slot to a
                    // stop gate that halts on the cancelled window forever.
                    return self.withhold(
                        intent,
                        WithheldReason::Cancelled,
                        &format!(
                            "{} was cancelled outside the plan before its open was recorded",
                            view.operation
                        ),
                    );
                }
                Ok(Some(view)) if view.maintenance && view.slot == slot => {
                    return self.finish(
                        intent,
                        StepOutcome::MaintenanceOpened {
                            operation: view.operation,
                            revision: view.revision,
                        },
                    );
                }
                Ok(Some(view)) => {
                    return self.halt(
                        Some(slot),
                        RecoveryCause::MaintenanceRefused,
                        RecoveryChoice::ClearBlockerThenResume,
                        format!(
                            "request {} started {} on another node",
                            intent.request, view.operation
                        ),
                    );
                }
                Ok(None) if cancelled => {
                    // The request opened no window and the plan is cancelled.
                    // Never dispatch the outstanding MaintainNode for a
                    // cancelled plan: a fresh open would raise a window the
                    // cancellation then has to close.
                    return self.withhold(
                        intent,
                        WithheldReason::Cancelled,
                        "the plan was cancelled before the window opened",
                    );
                }
                Ok(None) => match self.dispatch_open(intent, revision, &mut uncertain).await? {
                    OpenProgress::Settled => return Ok(()),
                    OpenProgress::Retry(failure) => failure,
                },
                Err(error) => error.to_string(),
            };
            if Instant::now() >= deadline {
                return self.halt(
                    Some(slot),
                    RecoveryCause::ClusterUnreachable,
                    RecoveryChoice::RestoreConnectivityThenResume,
                    failure,
                );
            }
            self.pause().await;
        }
    }

    /// Dispatch the open once and classify its outcome. A refusal is final only
    /// while no earlier copy of this request and revision is uncertain, so an
    /// uncertain dispatch downgrades a later refusal to a retry rather than a
    /// withheld outcome, leaving a late copy free to open the window.
    async fn dispatch_open(
        &mut self,
        intent: &StepIntent,
        revision: MembershipRevision,
        uncertain: &mut bool,
    ) -> Result<OpenProgress, RollingError> {
        let slot = intent.target.slot;
        match self
            .cluster
            .open_maintenance(intent.request, revision, slot)
            .await
        {
            Ok(mutation) => {
                tracing::info!(
                    slot = slot.0,
                    operation = mutation.operation.0,
                    "The maintenance window {} on {slot} is open.",
                    mutation.operation
                );
                self.finish(
                    intent,
                    StepOutcome::MaintenanceOpened {
                        operation: mutation.operation,
                        revision: mutation.revision,
                    },
                )?;
                Ok(OpenProgress::Settled)
            }
            Err(ControlError::RevisionChanged) => {
                self.withhold(
                    intent,
                    WithheldReason::RevisionChanged,
                    "the revision moved",
                )?;
                Ok(OpenProgress::Settled)
            }
            Err(ControlError::OperationActive) => {
                self.withhold(
                    intent,
                    WithheldReason::OperationActive,
                    "another operation is active",
                )?;
                Ok(OpenProgress::Settled)
            }
            Err(error @ (ControlError::RequestMismatch | ControlError::Refused(_)))
                if !*uncertain =>
            {
                self.withhold(intent, WithheldReason::Refused, &error.to_string())?;
                self.halt(
                    Some(slot),
                    RecoveryCause::MaintenanceRefused,
                    RecoveryChoice::ClearBlockerThenResume,
                    error.to_string(),
                )?;
                Ok(OpenProgress::Settled)
            }
            Err(error @ ControlError::Uncertain(_)) => {
                *uncertain = true;
                Ok(OpenProgress::Retry(error.to_string()))
            }
            Err(error) => Ok(OpenProgress::Retry(error.to_string())),
        }
    }

    /// Record that the server cancelled the slot's window before any stop, so
    /// the slot is untouched again and the plan opens a new window for it.
    pub(super) fn forget_cancelled_window(
        &mut self,
        operation: OperationId,
        target: StepTarget,
        detail: &str,
    ) -> Result<(), RollingError> {
        let slot = target.slot;
        let intent = self.intend(
            IntendedEffect::CloseMaintenance,
            ExpectedPrior {
                operation: Some(operation),
                ..ExpectedPrior::default()
            },
            target,
        )?;
        tracing::warn!(
            slot = slot.0,
            operation = operation.0,
            "The maintenance window {operation} on {slot} was cancelled outside the plan before any stop."
        );
        self.withhold(&intent, WithheldReason::Cancelled, detail)
    }
}
