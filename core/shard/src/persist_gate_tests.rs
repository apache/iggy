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

use super::*;

fn rebuild() -> VsrAction {
    VsrAction::RebuildPipeline {
        from_op: 3,
        to_op: 9,
    }
}

#[test]
fn given_view_change_actions_when_split_should_keep_locals_out_of_the_gate() {
    // The exact action shape `complete_view_change_as_primary` emits
    // after it already flipped status/log_view and cleared its pipeline.
    // The regression: a failed superblock persist used to drop the whole
    // vec, and losing `RebuildPipeline` leaves a primary that discards
    // every backup PrepareOk for the orphaned window as UnknownPrepare.
    let actions = vec![
        VsrAction::SendStartView {
            view: 4,
            op: 9,
            commit: 3,
            incarnation: 0,
            target: None,
            group: 7,
            suffix: Vec::new(),
        },
        VsrAction::CommitJournal,
        rebuild(),
    ];
    let (local, wire) = split_local_actions(actions);
    assert!(
        local.iter().all(|action| matches!(
            action,
            VsrAction::CommitJournal | VsrAction::RebuildPipeline { .. }
        )),
        "locals must hold exactly the act-side actions"
    );
    assert_eq!(local.len(), 2, "both act-side actions survive the gate");
    assert_eq!(wire.len(), 1, "only the send is fenced by the persist");
    assert!(matches!(wire[0], VsrAction::SendStartView { .. }));
}

#[test]
fn given_send_only_actions_when_split_should_leave_locals_empty() {
    let actions = vec![VsrAction::SendStartViewChange { view: 2, group: 7 }];
    let (local, wire) = split_local_actions(actions);
    assert!(local.is_empty());
    assert_eq!(wire.len(), 1);
}

#[test]
fn given_a_local_write_retry_when_split_should_keep_it_out_of_the_gate() {
    // A withheld superblock persist must not drop the only action that
    // recovers the primary's vote.
    let (local, wire) = split_local_actions(vec![VsrAction::RetryLocalWrite { op: 4 }]);
    assert!(matches!(
        local.as_slice(),
        [VsrAction::RetryLocalWrite { op: 4 }]
    ));
    assert!(wire.is_empty());
}
