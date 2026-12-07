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

//! Who parked the log decides what it means.

use consensus::{LocalPipeline, Sequencer, VsrConsensus};
use iggy_binary_protocol::{Command, PrepareHeader, RequestPreparesHeader};
use message_bus::IggyMessageBus;
use server_common::Message;

use super::{
    MergedLog, adopted_suffix_head, pending_covers_suffix, repair_op_in_scope, repair_serve_ceiling,
};

fn header(op: u64) -> PrepareHeader {
    PrepareHeader {
        command: Command::Prepare,
        op,
        ..Default::default()
    }
}

/// A view that started at op 100 with commit 98.
fn parked() -> MergedLog {
    MergedLog {
        op_head: 100,
        commit_max: 98,
        headers: (98..=100).rev().map(header).collect(),
        committed_elsewhere: Vec::new(),
    }
}

#[test]
fn given_a_backup_with_a_parked_log_when_repairing_above_the_view_head_should_accept() {
    // A backup keeps its parked `StartView` suffix for the whole view, so at
    // op 200 the parked head is 100 ops stale. Reading it as a repair scope
    // silently discards the served op: the retry loops, the commit walk
    // freezes, checkpointing stops, and the backup stops acking.
    assert!(
        repair_op_in_scope(Some(&parked()), false, 149, 150),
        "a backup repairs for the whole view, not just the view-start range"
    );
}

#[test]
fn given_a_backup_with_a_parked_log_when_repairing_below_commit_min_should_reject() {
    // A backup's parked log grants no licence to re-ingest committed ops.
    assert!(!repair_op_in_scope(Some(&parked()), false, 149, 149));
}

#[test]
fn given_a_primary_elect_when_repairing_toward_its_merged_log_should_use_it_as_the_scope() {
    let pending = parked();
    // Inside the merged range, including inherited headers below `commit_min`.
    assert!(repair_op_in_scope(Some(&pending), true, 99, 98));
    assert!(repair_op_in_scope(Some(&pending), true, 99, 100));
    // Outside it: the primary-elect is not repairing toward these.
    assert!(!repair_op_in_scope(Some(&pending), true, 99, 101));
    assert!(!repair_op_in_scope(Some(&pending), true, 99, 97));
    // With nothing parked, the ordinary commit-point rule applies.
    assert!(!repair_op_in_scope(None, false, 149, 149));
    assert!(repair_op_in_scope(None, false, 149, 150));
}

#[test]
fn given_a_primary_elect_when_an_op_is_committed_elsewhere_should_accept_it() {
    let mut pending = parked();
    pending.committed_elsewhere.push(header(42));
    assert!(repair_op_in_scope(Some(&pending), true, 99, 42));
}

#[test]
fn given_a_repair_request_when_serving_should_clamp_to_the_frontier_but_not_below_it() {
    let consensus = VsrConsensus::new(1, 0, 3, 0, IggyMessageBus::new(0), LocalPipeline::new());
    consensus.init();
    consensus.advance_commit_max(40);
    consensus.sequencer().set_sequence(90);
    let ceiling = |to_op| {
        let request = Message::<RequestPreparesHeader>::new(std::mem::size_of::<
            RequestPreparesHeader,
        >())
        .transmute_header(|_, header: &mut RequestPreparesHeader| {
            header.command = Command::RequestPrepares;
            header.cluster = consensus.cluster();
            header.size = u32::try_from(std::mem::size_of::<RequestPreparesHeader>()).unwrap();
            header.view = consensus.view();
            header.from_op = 1;
            header.to_op = to_op;
        });
        repair_serve_ceiling(request.header(), &consensus)
    };
    // `validate` accepts any `to_op >= from_op` and the serve path walks op by
    // op with no `.await`, so an unclamped ceiling hangs the whole shard.
    assert_eq!(ceiling(u64::MAX), 90);
    assert_eq!(ceiling(50), 50);
    // The suffix a new primary repairs toward sits above every commit point,
    // so clamping to `commit_max` alone deadlocks the view change.
    assert_eq!(ceiling(90), 90);
    // `commit_max` above the local head still counts: heartbeats outrun prepares.
    consensus.advance_commit_max(120);
    assert_eq!(ceiling(u64::MAX), 120);
}

#[test]
fn given_an_adopted_suffix_when_live_head_advances_should_preserve_its_repair_boundary() {
    let pending = parked();
    assert_eq!(adopted_suffix_head(&pending, 98, 100), Some(100));
    assert_eq!(adopted_suffix_head(&pending, 98, 101), Some(100));
    assert_eq!(adopted_suffix_head(&pending, 99, 101), Some(100));
    assert_eq!(adopted_suffix_head(&pending, 100, 101), None);
    // A parked head ABOVE the local head is a different shape -- ops this
    // replica has not sequenced at all -- and stays out of scope.
    assert_eq!(adopted_suffix_head(&pending, 98, 99), None);
    let suffix = adopted_suffix_head(&pending, 98, 101);
    assert_eq!(
        super::partition_repair_fetch_to_op(0, 98, suffix),
        Some(100)
    );
    assert_eq!(
        super::partition_repair_fetch_to_op(98, 98, suffix),
        Some(100)
    );
    assert_eq!(super::partition_repair_fetch_to_op(0, 98, None), Some(98));
    assert_eq!(super::partition_repair_fetch_to_op(98, 98, None), None);
    let mut missing = pending;
    missing.headers.retain(|header| header.op != 99);
    assert_eq!(adopted_suffix_head(&missing, 98, 101), None);
}

#[test]
fn given_a_walk_at_the_fetch_ceiling_when_repair_done_lands_should_not_request_a_chunk() {
    assert_eq!(super::partition_repair_next_chunk(Some(4), 7, 8), Some(8));
    // A held run short of the requested chunk leaves the remainder to the
    // stall retry, so a peer with nothing new to serve is not re-asked at once.
    assert_eq!(super::partition_repair_next_chunk(Some(8), 7, 9), None);
    // Progress that reached the ceiling has nothing left to ask for: the
    // sweep closes the session, and `9..=8` is not a range.
    assert_eq!(super::partition_repair_next_chunk(Some(7), 8, 8), None);
    assert_eq!(super::partition_repair_next_chunk(Some(7), 9, 8), None);
}

#[test]
fn given_a_cut_window_when_repair_done_lands_should_pull_from_the_held_run() {
    assert_eq!(super::partition_repair_next_chunk(None, 2, 8), Some(3));
    assert_eq!(super::partition_repair_next_chunk(None, 8, 8), None);
}

#[test]
fn given_a_cut_window_when_the_sweep_runs_should_re_request_before_the_retry_timer() {
    assert!(super::partition_repair_retry_due(None, 1, 10));
    assert!(!super::partition_repair_retry_due(Some(3), 9, 10));
    assert!(super::partition_repair_retry_due(Some(3), 10, 10));
}

#[test]
fn given_a_parked_view_when_fetching_above_commit_should_require_dense_canonical_suffix() {
    let pending = parked();
    assert!(pending_covers_suffix(&pending, 98, 100));

    let mut missing = pending.clone();
    missing.headers.retain(|header| header.op != 99);
    assert!(!pending_covers_suffix(&missing, 98, 100));

    let mut wrong_frontier = pending;
    wrong_frontier.commit_max = 99;
    assert!(!pending_covers_suffix(&wrong_frontier, 98, 100));
}
