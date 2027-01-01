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

use super::{Gate, RecoveryCause, RecoveryChoice, ReleaseState};

/// The halt for a release state that no longer matches the accepted plan.
pub(super) fn release_gate(planned: &ReleaseState, current: &ReleaseState) -> Gate {
    let (choice, detail) = release_change(planned, current);
    Gate::Halt(RecoveryCause::MaintenanceRefused, choice, detail)
}

/// What changed between the release state a plan was accepted with and the
/// current one, and the recovery choice that can still clear it.
pub fn release_change(planned: &ReleaseState, current: &ReleaseState) -> (RecoveryChoice, String) {
    let mut changes = Vec::new();
    if current.activation_level != planned.activation_level {
        changes.push(format!(
            "the activation level changed from {} to {}",
            planned.activation_level.0, current.activation_level.0
        ));
    }
    if let Some(pending) = current.pending_activation {
        changes.push(format!("an activation to level {} is pending", pending.0));
    }
    if current.replica_auth != planned.replica_auth {
        let state = |enabled| if enabled { "on" } else { "off" };
        changes.push(format!(
            "replica authentication is {}, the plan has it {}",
            state(current.replica_auth),
            state(planned.replica_auth)
        ));
    }
    // A published activation level never goes down, so no blocker can be
    // cleared to make it match the plan again.
    let choice = if current.activation_level == planned.activation_level {
        RecoveryChoice::ClearBlockerThenResume
    } else {
        RecoveryChoice::CancelThenReassess
    };
    (choice, format!("{} after assessment", changes.join(", ")))
}
