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
    CoordinatedKind, CoordinatedPlan, CoordinatedRestart, PlanState, Progress, RecoveryCause,
    RecoveryChoice, RecoveryRequired, RehearsalReport, ReleaseState, RestartExecutor, set_halt,
    stop_failed,
};
use crate::ids::NodeSlot;
use crate::rolling::{METADATA_NAMESPACE, release_change};

impl<E: RestartExecutor> CoordinatedRestart<E> {
    /// Halt a restart before the stop of `slot` once its release state moved
    /// since assessment, while enough voters still run to answer the read.
    pub(super) async fn check_release(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        slot: NodeSlot,
    ) -> Result<(), RecoveryRequired> {
        let Some(assessed) = assessed_release(&plan.plan) else {
            return Ok(());
        };
        if !quorum_runs(plan) {
            return Ok(());
        }
        let current = self
            .executor
            .release_state(&plan.plan)
            .await
            .map_err(|error| stop_failed(slot, &error))?;
        if current == assessed {
            return Ok(());
        }
        let (choice, detail) = release_change(&assessed, &current);
        Err(RecoveryRequired {
            slot: Some(slot),
            cause: RecoveryCause::StopNotSafe,
            choice,
            detail,
        })
    }
}

/// The halt before selection for a backup whose source rehearsal reports
/// another activation than the assessment.
pub(super) fn rehearsed_release(
    plan: &CoordinatedPlan,
    rehearsal: &RehearsalReport,
) -> Option<RecoveryRequired> {
    let assessed = assessed_release(plan)?;
    // Replica authentication comes from the launch configuration, not from
    // the disks, so the backup proves only the activation state.
    let found = ReleaseState {
        replica_auth: assessed.replica_auth,
        ..rehearsal.release?
    };
    if found == assessed {
        return None;
    }
    let (_, detail) = release_change(&assessed, &found);
    // Every slot is stopped, so no pending activation can be cancelled now.
    Some(set_halt(
        RecoveryCause::RehearsalFailed,
        RecoveryChoice::CancelThenReassess,
        format!("the source rehearsal of the backup shows that {detail}"),
    ))
}

/// The release state a restart was assessed at, `None` for a restore.
fn assessed_release(plan: &CoordinatedPlan) -> Option<ReleaseState> {
    if plan.kind != CoordinatedKind::Restart {
        return None;
    }
    let observed = &plan.assessment.as_ref()?.observation;
    Some(ReleaseState {
        activation_level: observed.activation_level,
        pending_activation: observed.pending_activation,
        replica_auth: observed.replica_auth,
    })
}

/// Whether the metadata voters the plan has not stopped yet form a quorum.
fn quorum_runs(plan: &PlanState<CoordinatedPlan>) -> bool {
    let Some(voters) = plan.plan.assessment.as_ref().and_then(|inputs| {
        inputs
            .observation
            .groups
            .iter()
            .find(|group| group.namespace == METADATA_NAMESPACE)
            .map(|group| &group.voters)
    }) else {
        return false;
    };
    let stopped = Progress::of(plan).stopped;
    voters.difference(&stopped).count() * 2 > voters.len()
}
