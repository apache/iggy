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

//! The three rules a standing metadata repair session lives by: who it is
//! opened against, when it is closed, and when a walked terminator pulls
//! the next chunk of its window.
//!
//! All three wedge the plane rather than failing loudly. A session fences
//! every other arming site and holds the gap debounce at zero while it
//! stands, so one opened against nobody, or kept past the view that decided
//! its window, or that stops pulling chunks, pins the commit frontier with
//! nothing else able to arm.

use super::{
    MetadataRepairSession, gap_repair_peer, metadata_repair_superseded, next_repair_peer,
    next_transfer_peer, repair_chunk_walked, stalled_repair_from_op,
};

/// Armed at view 3, against the window `11..=20`.
const fn session() -> MetadataRepairSession {
    MetadataRepairSession {
        nonce: 7,
        from_op: 11,
        to_op: 20,
        view: 3,
        peer: 0,
        idle_ticks: 0,
        transfer_refused: false,
    }
}

/// A merged-log session must re-ask for the op the coverage scan reported, even
/// once the walk has passed it. Coverage is about the journal ENTRY; an op can
/// be applied and still have no entry to serve, which is exactly what
/// `committed_elsewhere` reports.
#[test]
fn given_a_dropped_response_below_commit_min_when_retrying_should_still_ask_for_it() {
    assert_eq!(
        stalled_repair_from_op(5, 6, true),
        5,
        "clamping to commit_min + 1 would retry from 7 and skip the reported hole"
    );
}

/// The tail-repair session is the other way round: its window is the commit gap,
/// so ops the walk consumed must not be re-requested.
#[test]
fn given_a_walked_window_when_retrying_a_tail_session_should_open_above_it() {
    assert_eq!(stalled_repair_from_op(5, 6, false), 7);
    assert_eq!(
        stalled_repair_from_op(11, 3, false),
        11,
        "the arm floor still holds, so no retry asks for compacted ops"
    );
}

#[test]
fn given_a_gap_stopped_backup_when_picking_a_peer_should_ask_the_primary() {
    assert_eq!(gap_repair_peer(2, 3, Some(0)), Some(0));
    assert_eq!(gap_repair_peer(1, 5, Some(3)), Some(3));
}

#[test]
fn given_a_gap_stopped_primary_when_picking_a_peer_should_never_ask_itself() {
    // The case `maybe_request_metadata_repair`'s self-guard exists for: no
    // other site re-drives a settled primary's own hole, and a
    // self-addressed request fails to send AFTER the session is recorded.
    for replica_count in 2..=7u8 {
        for primary in 0..replica_count {
            let peer = gap_repair_peer(primary, replica_count, Some(primary));
            assert_ne!(peer, Some(primary), "count {replica_count}");
            assert!(peer.is_some(), "count {replica_count}");
        }
    }
}

#[test]
fn given_an_unknown_primary_when_picking_a_peer_should_walk_the_ring() {
    assert_eq!(gap_repair_peer(0, 5, None), Some(1));
    assert_eq!(next_transfer_peer(0, 1, 5, None), 2);
    assert_eq!(next_transfer_peer(0, 4, 5, None), 1);
}

#[test]
fn given_a_solo_group_when_picking_a_peer_should_answer_nobody() {
    assert_eq!(gap_repair_peer(0, 1, Some(0)), None);
}

#[test]
fn given_a_silent_peer_when_the_stall_budget_is_spent_should_rotate_off_it() {
    // Re-arming against the peer that just went quiet spends another whole
    // budget on it, and the ring is the only thing that names anyone else.
    for replica_count in 3..=7u8 {
        for primary in 0..replica_count {
            let self_id = (primary + 1) % replica_count;
            let failed = gap_repair_peer(self_id, replica_count, Some(primary)).expect("a peer");
            let next = next_transfer_peer(self_id, failed, replica_count, Some(primary));
            assert_ne!(next, failed, "count {replica_count}, primary {primary}");
            assert_ne!(next, self_id, "count {replica_count}, primary {primary}");
        }
    }
}

#[test]
fn given_two_replicas_when_the_stall_budget_is_spent_should_name_the_same_peer_back() {
    // Which is how the caller reads "nobody else to ask" and drops the
    // session instead of re-arming it.
    assert_eq!(next_transfer_peer(1, 0, 2, Some(0)), 0);
    assert_eq!(next_repair_peer(1, 0, 2), 0);
}

#[test]
fn given_a_five_replica_ring_when_repair_keeps_rotating_should_ask_every_other_replica() {
    // Going back to the primary after each backup alternates between two
    // peers, and in a group of five the other two would never be asked.
    const REPLICAS: u8 = 5;
    for self_id in 0..REPLICAS {
        for primary in (0..REPLICAS).filter(|&primary| primary != self_id) {
            let others: Vec<u8> = (0..REPLICAS).filter(|&peer| peer != self_id).collect();
            let mut asked = vec![primary];
            while asked.len() < others.len() {
                let failed = asked[asked.len() - 1];
                asked.push(next_repair_peer(self_id, failed, REPLICAS));
            }
            let lap_end = asked[asked.len() - 1];
            asked.sort_unstable();
            assert_eq!(asked, others, "self {self_id}, primary {primary}");
            assert_eq!(
                next_repair_peer(self_id, lap_end, REPLICAS),
                primary,
                "self {self_id}: a full lap must come back to the primary"
            );
        }
    }
}

#[test]
fn given_a_session_whose_window_is_walked_when_checked_should_be_superseded() {
    let session = session();
    assert!(metadata_repair_superseded(
        &session,
        session.to_op,
        session.view,
        true,
        false
    ));
    assert!(!metadata_repair_superseded(
        &session,
        session.to_op - 1,
        session.view,
        true,
        false
    ));
}

#[test]
fn given_a_session_armed_in_an_earlier_view_when_checked_should_be_superseded() {
    let session = session();
    assert!(metadata_repair_superseded(
        &session,
        0,
        session.view + 1,
        true,
        false
    ));
}

#[test]
fn given_a_replica_that_left_normal_when_checked_should_be_superseded() {
    let session = session();
    assert!(metadata_repair_superseded(
        &session,
        0,
        session.view,
        false,
        false
    ));
}

#[test]
fn given_a_primary_elect_repairing_its_merged_log_when_checked_should_stand() {
    // The one session that runs outside `Normal`;
    // `advance_pending_metadata_view` cannot start the view until its
    // window fills.
    let session = session();
    assert!(!metadata_repair_superseded(
        &session,
        0,
        session.view,
        false,
        true
    ));
    assert!(
        metadata_repair_superseded(&session, 0, session.view + 1, false, true),
        "not even the primary-elect's session survives the next view"
    );
}

#[test]
fn given_a_chunk_this_walk_moved_when_checked_should_pull_the_next_chunk() {
    assert!(repair_chunk_walked(5, 8, 12));
}

#[test]
fn given_a_chunk_the_tick_already_walked_when_checked_should_pull_the_next_chunk() {
    // `tick_metadata` walks the same journal, so the terminator can arrive
    // with nothing left for its own walk to move.
    assert!(repair_chunk_walked(12, 12, 12));
}

#[test]
fn given_a_window_still_holed_below_the_terminator_when_checked_should_wait_for_the_retry() {
    // A frame was lost inside the served chunk: re-requesting now would
    // race the retry timer for the same window.
    assert!(!repair_chunk_walked(5, 5, 12));
}
