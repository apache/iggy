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
    /// since assessment, while the voters still running can elect a primary
    /// to answer the read. Later stops go without it, and the source
    /// rehearsal of the backup covers them.
    pub(super) async fn check_release(
        &mut self,
        plan: &PlanState<CoordinatedPlan>,
        slot: NodeSlot,
    ) -> Result<(), RecoveryRequired> {
        let Some(assessed) = assessed_release(&plan.plan) else {
            return Ok(());
        };
        if !primary_electable(plan) {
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

/// Whether the metadata voters the plan has not stopped yet can elect a
/// primary, which the read needs when the previous stop took the primary.
fn primary_electable(plan: &PlanState<CoordinatedPlan>) -> bool {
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
    elects_primary(voters.len(), voters.difference(&stopped).count())
}

/// Whether `running` of `voters` metadata voters can elect a primary.
const fn elects_primary(voters: usize, running: usize) -> bool {
    running >= view_change_quorum(voters)
}

/// The voters of a group of `voters` that must join a view change, counted as
/// `consensus::quorum_view_change` counts them. The replication quorum stops
/// growing at three, so from seven voters on a majority cannot elect a
/// primary.
const fn view_change_quorum(voters: usize) -> usize {
    const REPLICATION_QUORUM_MAX: usize = 3;
    if voters == 2 {
        return 2;
    }
    let replication = voters.div_ceil(2);
    let replication = if replication < REPLICATION_QUORUM_MAX {
        replication
    } else {
        REPLICATION_QUORUM_MAX
    };
    voters - replication + 1
}

#[cfg(test)]
mod tests {
    use super::{elects_primary, view_change_quorum};

    #[test]
    fn given_each_group_size_when_counting_the_view_change_quorum_should_match_consensus() {
        for voters in 1..=u8::MAX {
            assert_eq!(
                view_change_quorum(usize::from(voters)),
                consensus::quorum_view_change(voters),
                "{voters} voters"
            );
        }
    }

    /// The third stop of seven voters can take the primary, and the four
    /// voters left are a majority that cannot elect a successor.
    #[test]
    fn given_four_of_seven_voters_running_when_checking_the_release_should_skip_the_live_read() {
        assert!(!elects_primary(7, 4));
        assert!(elects_primary(7, 5));
        assert!(!elects_primary(5, 2));
        assert!(elects_primary(5, 3));
        assert!(!elects_primary(3, 1));
        assert!(elects_primary(3, 2));
    }
}
