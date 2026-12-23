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
    Gate, MemberRole, MembersView, NodeHealth, NodeSlot, PlanState, RecoveryCause, RecoveryChoice,
    RollingPlan, unready_voter,
};

/// A halt when the voters and learners differ from the accepted plan, naming
/// every node that joined, left or changed its role.
pub(super) fn roster_gate(plan: &PlanState<RollingPlan>, members: &MembersView) -> Option<Gate> {
    let changes = roster_changes(plan, members);
    if changes.is_empty() {
        return None;
    }
    Some(Gate::Halt(
        RecoveryCause::MaintenanceRefused,
        RecoveryChoice::ClearBlockerThenResume,
        format!(
            "the voter or learner roster differs from the accepted plan: {}",
            changes.join(", ")
        ),
    ))
}

/// The roster gate a step that closes a window must pass. A cancelled plan
/// only closes windows and starts nothing new, so a roster change does not
/// make that close unsafe and must not hold the plan open.
pub(super) fn closing_roster_gate(
    plan: &PlanState<RollingPlan>,
    members: &MembersView,
) -> Option<Gate> {
    if plan.cancel_requested {
        return None;
    }
    roster_gate(plan, members)
}

/// The first voter other than `except` that is not ready, among the planned
/// voters, or among the current voters once the plan is cancelled, because a
/// cancelled plan no longer requires the planned roster.
pub(super) fn closing_unready_voter(
    plan: &PlanState<RollingPlan>,
    members: &MembersView,
    except: Option<NodeSlot>,
) -> Option<NodeSlot> {
    if !plan.cancel_requested {
        return unready_voter(plan, members, except);
    }
    members
        .members
        .iter()
        .filter(|member| member.role == MemberRole::Voter && Some(member.slot) != except)
        .find(|member| member.health != NodeHealth::Ready)
        .map(|member| member.slot)
}

fn roster_changes(plan: &PlanState<RollingPlan>, members: &MembersView) -> Vec<String> {
    let active: Vec<_> = members
        .members
        .iter()
        .filter(|member| member.role != MemberRole::None)
        .collect();
    let mut changes = Vec::new();
    for member in &active {
        let planned_voter = plan.plan.voters.contains(&member.slot);
        if !plan.plan.disks.contains_key(&member.slot) {
            changes.push(format!("{} joined as {}", member.slot, member.role));
        } else if (member.role == MemberRole::Voter) != planned_voter {
            let planned = if planned_voter {
                MemberRole::Voter
            } else {
                MemberRole::Learner
            };
            changes.push(format!(
                "{} is a {}, the plan has a {planned}",
                member.slot, member.role
            ));
        }
    }
    for slot in plan.plan.disks.keys() {
        if !active.iter().any(|member| member.slot == *slot) {
            changes.push(format!("{slot} left"));
        }
    }
    changes
}
