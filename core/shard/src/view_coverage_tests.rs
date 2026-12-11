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

//! Holding an op is not holding the view's op.

use super::{
    MergedLog, ScanFloor, applied_history_agreement, applied_history_divergence,
    view_fences::first_op_not_covered,
};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};

/// What a caught-up replica passes: nothing compacted, nothing lagging.
fn caught_up(pending: &MergedLog) -> ScanFloor {
    ScanFloor {
        repair_floor: 0,
        commit_min: pending.commit_max,
    }
}

fn sealed(op: u64, request: u64) -> PrepareHeader {
    let mut header = PrepareHeader {
        command: Command::Prepare,
        operation: Operation::CreateStream,
        op,
        request,
        ..Default::default()
    };
    header.checksum = header.identity_checksum();
    header
}

/// A view whose log runs `from..=to` over `request`, hash-chained.
fn view_log(from: u64, to: u64, request: u64) -> MergedLog {
    let mut parent = sealed(from - 1, request).checksum;
    let mut headers = Vec::new();
    for op in from..=to {
        let mut header = sealed(op, request);
        header.parent = parent;
        header.checksum = header.identity_checksum();
        parent = header.checksum;
        headers.push(header);
    }
    headers.reverse();
    MergedLog {
        op_head: to,
        commit_max: from,
        headers,
        committed_elsewhere: Vec::new(),
    }
}

#[test]
fn given_view_contradicting_an_applied_op_when_checked_should_report_it() {
    // Applied through 5 from one history; the view's op 5 is another. Only a
    // state transfer can replace an applied op. The view stops at 5, so no
    // header above the floor can give it away through its parent.
    let pending = view_log(4, 5, 1);
    let applied = sealed(5, 9).checksum;
    assert_eq!(
        applied_history_divergence(&pending, 5, |op| (op == 5).then_some(applied)),
        Some(5)
    );
}

#[test]
fn given_evicted_applied_head_when_view_names_another_parent_should_report_it() {
    // The journal evicted everything applied, so the view's first op above the
    // floor is the only witness: its parent is not the checksum this replica
    // wrote at op 4, so the WAL would refuse it.
    let pending = view_log(5, 7, 1);
    let applied_four = sealed(4, 9).checksum;
    assert_eq!(
        applied_history_divergence(&pending, 4, |op| (op == 4).then_some(applied_four)),
        Some(4)
    );
}

#[test]
fn given_applied_floor_zero_when_view_names_another_parent_should_report_nothing() {
    // Nothing is applied, so op 0 is no history this replica could lose.
    let pending = view_log(1, 3, 1);
    let local_zero = sealed(0, 9).checksum;
    assert_eq!(
        applied_history_divergence(&pending, 0, |op| (op == 0).then_some(local_zero)),
        None
    );
}

#[test]
fn given_divergent_applied_suffix_when_measuring_agreement_should_stop_below_it() {
    // Ops 1..=3 match the view, ops 4 and 5 were minted by this replica alone.
    // The divergence check reports op 5 first, so anything at or above op 4
    // counted as agreed would rebuild with a frontier the group never reached.
    let view = view_log(1, 5, 1);
    let local_suffix = view_log(4, 5, 9);
    let local: Vec<(u64, u128)> = view
        .headers
        .iter()
        .filter(|header| header.op <= 3)
        .chain(&local_suffix.headers)
        .map(|header| (header.op, header.checksum))
        .collect();
    let checksum_at = |op: u64| {
        local
            .iter()
            .find(|(local_op, _)| *local_op == op)
            .map(|(_, checksum)| *checksum)
    };
    let window = |ops: &[u64]| MergedLog {
        headers: view
            .headers
            .iter()
            .filter(|header| ops.contains(&header.op))
            .copied()
            .collect(),
        ..view.clone()
    };

    let with_agreed_op = window(&[5, 4, 3]);
    assert_eq!(
        applied_history_divergence(&with_agreed_op, 5, checksum_at),
        Some(5)
    );
    assert_eq!(
        applied_history_agreement(&with_agreed_op, 5, 5, checksum_at),
        Some(3)
    );

    let via_parent = window(&[5, 4]);
    assert_eq!(
        applied_history_agreement(&via_parent, 5, 5, checksum_at),
        Some(3)
    );

    let no_witness = window(&[5]);
    assert_eq!(
        applied_history_agreement(&no_witness, 5, 5, checksum_at),
        None
    );
}

#[test]
fn given_view_extending_applied_history_when_checked_should_report_nothing() {
    let pending = view_log(4, 7, 1);
    let applied: Vec<_> = pending
        .headers
        .iter()
        .map(|header| (header.op, header.checksum))
        .collect();
    let checksum_at = |op: u64| {
        applied
            .iter()
            .find(|(applied_op, _)| *applied_op == op)
            .map(|(_, checksum)| *checksum)
    };
    assert_eq!(applied_history_divergence(&pending, 4, checksum_at), None);
    assert_eq!(applied_history_divergence(&pending, 5, checksum_at), None);
    assert_eq!(
        applied_history_divergence(&pending, 4, |_| None),
        None,
        "an unknown local checksum is not evidence"
    );
    assert_eq!(
        applied_history_divergence(&pending, 4, |_| Some(super::CHECKSUM_UNSEALED)),
        None,
        "an unsealed local checksum is not evidence"
    );
    let mut unsealed = pending;
    for header in &mut unsealed.headers {
        header.checksum = super::CHECKSUM_UNSEALED;
    }
    assert_eq!(
        applied_history_divergence(&unsealed, 5, checksum_at),
        None,
        "an unsealed canonical checksum is not evidence"
    );
}

#[test]
fn given_a_diverging_entry_when_scanning_should_report_it_like_a_hole() {
    // Op 99 is present and is not the view's op 99. Reading presence as coverage
    // starts the view over an operation the view says is something else, which
    // `CommitJournal` then applies at or below the commit point unchecked.
    let pending = MergedLog {
        op_head: 100,
        commit_max: 98,
        headers: (98..=100).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: Vec::new(),
    };
    let held = [sealed(100, 1), sealed(99, 7), sealed(98, 1)];
    let missing = first_op_not_covered(&pending, caught_up(&pending), |op| {
        held.iter().find(|header| header.op == op).copied()
    });
    assert_eq!(missing, Some(99));
}

#[test]
fn given_an_evicted_committed_window_when_floored_should_start_the_view() {
    // The wedge behind the partition_state_transfer regressions: a survivor
    // that flushes on every commit holds NO resident journal header (the
    // flush evicts them), so a merged window opening on its own committed op
    // reads as a hole nothing can fill -- no repair re-journals a committed
    // op. The floor (local commit point) must count it as covered, or the
    // primary-elect parks in `ViewChange` forever and the rotation hands
    // primaryship to an empty rejoiner that then cannot be served the state
    // transfer it needs.
    let pending = MergedLog {
        op_head: 256,
        commit_max: 256,
        headers: vec![sealed(256, 1)],
        committed_elsewhere: Vec::new(),
    };
    let nothing_resident = |_: u64| None;
    assert_eq!(
        first_op_not_covered(&pending, caught_up(&pending), nothing_resident),
        Some(256),
        "unfloored, the evicted committed op reads as an unfillable hole"
    );
    assert_eq!(
        first_op_not_covered(
            &pending,
            ScanFloor {
                repair_floor: 256,
                commit_min: 256,
            },
            nothing_resident
        ),
        None,
        "floored at the local commit point, the view starts"
    );
}

#[test]
fn given_a_hole_below_the_merged_commit_point_when_scanning_should_report_it() {
    // Missed op 7 and kept taking prepares above it: the cluster committed
    // through 10 while this state machine stopped at 6. From the merged commit
    // point the view would start over the gap and the first quorum ack would
    // apply an op with 7..=10 never executed locally.
    let pending = MergedLog {
        op_head: 12,
        commit_max: 10,
        headers: (7..=12).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: Vec::new(),
    };
    let held: Vec<_> = (8..=12).map(|op| sealed(op, 1)).collect();
    let missing = first_op_not_covered(
        &pending,
        ScanFloor {
            repair_floor: 0,
            commit_min: 6,
        },
        |op| held.iter().find(|header| header.op == op).copied(),
    );
    assert_eq!(
        missing,
        Some(7),
        "a hole below the merged commit point must park the view change"
    );
}

#[test]
fn given_a_contiguous_prefix_when_scanning_should_open_at_the_merged_commit_point() {
    // Nothing missing below, so both bounds coincide. Op 9 is held but is not
    // the view's op 9, so the commit point itself is still identity-checked.
    let pending = MergedLog {
        op_head: 12,
        commit_max: 9,
        headers: (9..=12).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: Vec::new(),
    };
    let held: Vec<_> = (9..=12)
        .map(|op| sealed(op, if op == 9 { 7 } else { 1 }))
        .collect();
    let missing = first_op_not_covered(&pending, caught_up(&pending), |op| {
        held.iter().find(|header| header.op == op).copied()
    });
    assert_eq!(
        missing,
        Some(9),
        "the merged commit point stays in scope when the prefix is contiguous"
    );
}

#[test]
fn given_a_held_run_below_the_hole_when_scanning_should_walk_to_the_hole() {
    // The span the widened floor buys, and the one that costs: the open sits
    // well below the merged commit point, the ops between are all held, and the
    // scan must walk them to reach 15. A scan that stopped on its first probe
    // would find op 4 covered and never look further.
    let pending = MergedLog {
        op_head: 22,
        commit_max: 20,
        headers: (4..=22).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: Vec::new(),
    };
    let held: Vec<_> = (4..=22)
        .filter(|op| *op != 15)
        .map(|op| sealed(op, 1))
        .collect();
    let missing = first_op_not_covered(
        &pending,
        ScanFloor {
            repair_floor: 0,
            commit_min: 3,
        },
        |op| held.iter().find(|header| header.op == op).copied(),
    );
    assert_eq!(
        missing,
        Some(15),
        "the scan must walk the held run below the merged commit point, not stop at its \
         first covered probe"
    );
}

#[test]
fn given_a_committed_elsewhere_op_below_the_open_when_scanning_should_still_report_it() {
    // `committed_elsewhere` sits outside the merged window, so the fallback is
    // floored at `repair_floor` and not at the scan's open. Which is why the
    // repair window floors at the op reported here: a retry reopening at
    // `opens_at` would skip op 5 forever.
    let pending = MergedLog {
        op_head: 12,
        commit_max: 10,
        headers: (7..=12).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: vec![sealed(5, 1)],
    };
    let held: Vec<_> = (7..=12).map(|op| sealed(op, 1)).collect();
    let floor = ScanFloor {
        repair_floor: 0,
        commit_min: 6,
    };
    assert_eq!(floor.opens_at(&pending), 7);
    let missing = first_op_not_covered(&pending, floor, |op| {
        held.iter().find(|header| header.op == op).copied()
    });
    assert_eq!(
        missing,
        Some(5),
        "an op committed elsewhere and below the open is still uncovered"
    );
}

#[test]
fn given_a_diverging_entry_committed_elsewhere_when_scanning_should_report_it() {
    // Identity binds below the canonical window too: a held op 8 that is not the
    // op 8 the other senders committed must park the view like a hole.
    let pending = MergedLog {
        op_head: 12,
        commit_max: 10,
        headers: (10..=12).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: (7..=9).rev().map(|op| sealed(op, 1)).collect(),
    };
    let held: Vec<_> = (7..=12)
        .map(|op| sealed(op, if op == 8 { 7 } else { 1 }))
        .collect();
    let missing = first_op_not_covered(
        &pending,
        ScanFloor {
            repair_floor: 0,
            commit_min: 6,
        },
        |op| held.iter().find(|header| header.op == op).copied(),
    );
    assert_eq!(
        missing,
        Some(8),
        "a held op that differs from the one committed elsewhere is not covered"
    );
}

#[test]
fn given_a_hole_when_scoping_repair_should_admit_the_missing_op() {
    // Coverage and scope must agree: the scan parks on op 7, so op 7's repaired
    // prepare must be ingested. From the merged commit point it would be
    // requested and then refused.
    let pending = MergedLog {
        op_head: 12,
        commit_max: 10,
        headers: (7..=12).rev().map(|op| sealed(op, 1)).collect(),
        committed_elsewhere: Vec::new(),
    };
    assert!(
        super::repair_op_in_scope(Some(&pending), true, 6, 7),
        "the op the coverage scan parked on must be in repair scope"
    );
}

#[test]
fn given_a_source_list_when_rotating_should_walk_it_as_a_ring() {
    use super::next_view_repair_peer;

    let sources = [1u8, 2, 3];
    assert_eq!(next_view_repair_peer(&sources, None), Some(1));
    assert_eq!(next_view_repair_peer(&sources, Some(1)), Some(2));
    assert_eq!(
        next_view_repair_peer(&sources, Some(2)),
        Some(3),
        "a filter answers 1 here and never reaches the third sender"
    );
    assert_eq!(
        next_view_repair_peer(&sources, Some(3)),
        Some(1),
        "the walk wraps"
    );
}

#[test]
fn given_a_sole_or_absent_source_when_rotating_should_report_nobody_left() {
    use super::next_view_repair_peer;

    assert_eq!(next_view_repair_peer(&[], None), None);
    assert_eq!(next_view_repair_peer(&[], Some(1)), None);
    assert_eq!(
        next_view_repair_peer(&[1], Some(1)),
        None,
        "the only sender is the one that went quiet"
    );
    assert_eq!(
        next_view_repair_peer(&[2, 3], Some(9)),
        Some(2),
        "a peer no longer in the list means nothing here has been tried yet"
    );
}
