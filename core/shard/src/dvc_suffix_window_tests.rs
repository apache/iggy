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

//! The suffix window's floor is a scan bound, not a commit point.
//!
//! Reading the lowest suffix op back as a proven commit point assumes suffix
//! generation stops at the sender's commit. These pin the two paths that break
//! that premise, so it cannot be quietly reintroduced.

#![expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]

use super::{DVC_HEADERS_MAX, build_dvc_suffix};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};

/// A real prepare at `op`. The operation must not be `Reserved`: that is
/// exactly `dvc_blank`, and `dvc_header_kind` classifies by equality with it.
fn held(op: u64) -> PrepareHeader {
    PrepareHeader {
        command: Command::Prepare,
        operation: Operation::CreateStream,
        op,
        ..Default::default()
    }
}

/// The lowest op the built window describes.
fn floor(suffix: &consensus::DvcSuffix) -> Option<u64> {
    suffix.headers().last().map(|header| header.op)
}

/// A view's headers for `low..=high`, high-to-low as the suffix carries them.
fn view_headers(low: u64, high: u64) -> Vec<PrepareHeader> {
    (low..=high).rev().map(held).collect()
}

#[test]
fn given_an_adopted_view_when_the_journal_is_empty_should_report_its_headers_unnacked() {
    // A backup that adopted a `StartView` put the suffix in `pending_view_log`
    // and is still repairing bodies, so its journal holds nothing at those ops.
    // It reports the view's headers there instead of blanks. The merge still
    // counts each one above the commit point as a nack, since no body backs it.
    let view = view_headers(3, 5);
    let suffix = build_dvc_suffix(2, 0, |_| None, Some(&view), 0..=0);

    assert_eq!(
        suffix.len(),
        4,
        "the window rises to the view's head even with an empty journal"
    );
    assert_eq!(
        floor(&suffix),
        Some(2),
        "the floor is still the commit point"
    );
    assert_eq!(
        suffix.nack_bitset(),
        0,
        "a header held from the adopted view carries no nack bit"
    );
    assert_eq!(
        suffix.present_bitset(),
        0,
        "and its body is not servable, so no present bit either"
    );
}

#[test]
fn given_no_adopted_view_when_the_journal_is_empty_should_nack() {
    // The contrast: without an adopted view the same holes really are proof.
    let suffix = build_dvc_suffix(2, 5, |_| None, None, 0..=0);
    assert_eq!(
        suffix.nack_bitset(),
        0b0111,
        "ops 5, 4 and 3 nack; op 2 is the commit point"
    );
}

#[test]
fn given_an_unproven_prefix_when_building_dvc_should_neither_advertise_nor_nack_held_entries() {
    let view = view_headers(5, 6);
    let suffix = build_dvc_suffix(2, 6, |op| Some(held(op)), Some(&view), 3..=4);
    assert_eq!(
        suffix.present_bitset(),
        0b10011,
        "only ops 2, 5 and 6 are proven"
    );
    assert_eq!(
        suffix.nack_bitset(),
        0,
        "unknown held entries cannot be nacked"
    );
    assert_eq!(suffix.headers()[2], consensus::dvc_blank(4));
    assert_eq!(suffix.headers()[3], consensus::dvc_blank(3));
}

#[test]
fn given_an_unproven_copy_of_the_view_entry_should_not_report_it_header_only() {
    // Above the commit point the merge reads a header with no body as a nack,
    // and a replica that holds the view's entry may have acked it.
    let sealed = |op: u64, checksum: u128| PrepareHeader {
        checksum,
        ..held(op)
    };
    let view: Vec<_> = (3..=5).rev().map(|op| sealed(op, op.into())).collect();
    let different = u128::MAX;
    let journal = |op: u64| Some(sealed(op, if op == 4 { different } else { op.into() }));
    let suffix = build_dvc_suffix(2, 5, journal, Some(&view), 3..=u64::MAX);

    assert_eq!(suffix.nack_bitset(), 0);
    assert_eq!(
        suffix.present_bitset(),
        0b1000,
        "only the commit point is proven"
    );
    assert_eq!(suffix.headers()[0], consensus::dvc_blank(5));
    assert_eq!(suffix.headers()[2], consensus::dvc_blank(3));
    assert_eq!(
        suffix.headers()[1],
        view[1],
        "a different prepare at op 4 is no copy of the view's, so the view's header \
         still goes out"
    );
}

#[test]
fn given_an_adopted_view_when_the_journal_covers_part_should_prefer_the_journal() {
    // Journal first, so an op whose body this replica can serve keeps its
    // present bit; the view fills only what the journal is missing.
    let view = view_headers(3, 5);
    let suffix = build_dvc_suffix(2, 5, |op| (op == 5).then(|| held(op)), Some(&view), 0..=0);

    assert_eq!(suffix.len(), 4);
    assert_eq!(suffix.present_bitset(), 0b0001, "only op 5 is servable");
    assert_eq!(suffix.nack_bitset(), 0, "the view covers ops 4 and 3");

    // The head is the max of the two, never the view's alone.
    let short_view = view_headers(3, 4);
    let deeper = build_dvc_suffix(2, 6, |op| Some(held(op)), Some(&short_view), 0..=0);
    assert_eq!(deeper.headers().first().map(|header| header.op), Some(6));
    assert_eq!(deeper.present_bitset(), 0b1_1111, "ops 6 down to 2");
}

#[test]
fn given_a_blank_view_entry_should_not_report_it_as_held() {
    // A blank is the view saying "no header here", not one this replica holds.
    let mut view = view_headers(3, 5);
    view[1] = consensus::dvc_blank(4);
    let suffix = build_dvc_suffix(2, 0, |_| None, Some(&view), 0..=0);

    assert_eq!(suffix.nack_bitset(), 0b010, "only the blank op nacks");
}

#[test]
fn given_no_header_at_the_commit_point_should_report_it_blank_and_undecidable() {
    // The window's floor is the commit point, and a blank there is the one
    // entry that goes out with neither a header nor a nack. The merge scans
    // that op and may not discard it, so a quorum of these deadlocks the view
    // change. Pinned here because both compaction paths are meant to keep the
    // header alive precisely so this shape never leaves a healthy replica.
    let suffix = build_dvc_suffix(5, 5, |_| None, None, 0..=0);

    assert_eq!(suffix.len(), 1);
    assert_eq!(floor(&suffix), Some(5));
    assert_eq!(
        suffix.nack_bitset(),
        0,
        "the commit point is never nacked, whatever the journal says"
    );
    assert_eq!(suffix.present_bitset(), 0);
}

#[test]
fn given_a_window_at_the_depth_ceiling_when_building_should_floor_at_the_commit() {
    // At the deepest legal prepare-queue depth the window still starts exactly
    // at the commit point, so nothing is clamped and no op goes undescribed.
    // Config ceilings and `LocalPipeline::with_capacities` enforce the depth.
    let depth = DVC_HEADERS_MAX as u64 - 1;
    let commit = 500;
    let op = commit + depth;
    let suffix = build_dvc_suffix(commit, op, |op| Some(held(op)), None, 0..=0);

    assert_eq!(suffix.len(), DVC_HEADERS_MAX, "the widest window that fits");
    assert_eq!(
        floor(&suffix),
        Some(commit),
        "at the ceiling the floor is still the commit point"
    );
}

#[test]
fn given_a_window_past_the_depth_ceiling_when_building_should_clamp_above_the_commit() {
    // One op deeper and the window clamps: the floor sits 501 ops above the
    // sender's commit, with no marker on the frame saying so.
    let commit = 500;
    let op = commit + DVC_HEADERS_MAX as u64;
    let suffix = build_dvc_suffix(commit, op, |op| Some(held(op)), None, 0..=0);

    assert_eq!(suffix.len(), DVC_HEADERS_MAX);
    assert_eq!(
        floor(&suffix),
        Some(op - DVC_HEADERS_MAX as u64 + 1),
        "the clamped floor sits above the commit point"
    );
    assert!(floor(&suffix) > Some(commit));

    // Second path, at any depth: ops are 1-based, so commit 0 floors at op 1.
    let from_zero = build_dvc_suffix(0, 3, |op| Some(held(op)), None, 0..=0);
    assert_eq!(floor(&from_zero), Some(1));
}

#[test]
fn given_a_compacted_log_when_building_should_still_describe_the_commit_point() {
    // The commit point goes out blank AND un-nacked, so the merge can neither
    // adopt nor discard it: a quorum that all compacted to the same op deadlocks
    // and no further message fixes it. Both planes must keep that header
    // reachable (metadata's drain stops one op short, a partition serves it from
    // the evicted ring); nothing in `build_dvc_suffix` enforces it.
    let commit = 500;
    let compacted = |op: u64| (op >= commit).then(|| held(op));
    let suffix = build_dvc_suffix(commit, commit + 3, compacted, None, 0..=0);

    let commit_index = suffix.index_of(commit + 3, commit).expect("in window");
    assert!(
        suffix.valid_header_at(commit_index).is_some(),
        "a blank at the commit point is undecidable for the merge"
    );
    assert!(
        suffix.offers_body(commit_index),
        "the commit point must be servable, or the merge stalls waiting for a peer"
    );
    assert!(
        !suffix.nacks(commit_index),
        "the commit point can never be nacked"
    );
}
