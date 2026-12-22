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

//! What a primary publishes when it answers a `RequestStartView` probe.
//!
//! The answer is not a bare frontier report. A prober can hold a different
//! entry at an op at or below the announced commit point, left from a view
//! whose entry the change truncated, and the canonical headers are its only
//! way to find that out before it adopts the commit point.

use super::*;
use crate::LocalPipeline;
use crate::test_bus::NoopBus;
use crate::view_change_quorum::dvc_blank;
use iggy_binary_protocol::RequestStartViewHeader;

use server_common::sharding::METADATA_GROUP;

const PROBER: u8 = 1;

/// Replica 0 of 3, primary in view 0 with head `head` and commit point
/// `commit`, carrying a fresh suffix snapshot over `[commit + 1, head]`.
fn primary_with_suffix(head: u64, commit: u64) -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    consensus.init();
    consensus.sequencer().set_sequence(head);
    consensus.advance_commit_max(commit);
    // Tagged on `(head, commit)` as they stand now, so `local_dvc_suffix`
    // returns it rather than falling back to empty.
    let headers: Vec<PrepareHeader> = (commit + 1..=head).rev().map(dvc_blank).collect();
    let present = (1u128 << headers.len()) - 1;
    consensus.set_local_dvc_suffix(DvcSuffix::new(headers, 0, present));
    consensus
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the size of a wire header fits in a `u32`"
)]
fn probe(view: u32) -> RequestStartViewHeader {
    RequestStartViewHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: 1,
        size: size_of::<RequestStartViewHeader>() as u32,
        view,
        release: 0,
        command: Command::RequestStartView,
        replica: PROBER,
        reserved_frame: [0; 58],
        configuration_epoch: 0,
        group: METADATA_GROUP,
        partition_incarnation: 0,
        reserved: [0; 96],
        incarnation: 0,
    }
}

/// The suffix is the whole point: without it the prober cannot tell its own
/// op from the view's op at the same number, adopts the commit point, and
/// commits the stale entry.
#[test]
fn given_a_cached_suffix_when_answering_a_probe_should_publish_its_headers() {
    let consensus = primary_with_suffix(7, 5);

    let actions = consensus.handle_request_start_view(PlaneKind::Metadata, &probe(0));

    let [
        VsrAction::SendStartView {
            op,
            commit,
            suffix,
            target,
            ..
        },
    ] = &actions[..]
    else {
        panic!("a probe from a backup must be answered with one StartView: {actions:?}");
    };
    assert_eq!(*op, 7);
    assert_eq!(*commit, 5);
    assert_eq!(*target, Some(PROBER));
    assert_eq!(
        suffix.iter().map(|header| header.op).collect::<Vec<_>>(),
        vec![7, 6],
        "the answer must carry the view's canonical headers, high op first"
    );
}

/// `commit_max` legitimately runs ahead of the head, since a replica learns
/// the commit point before it holds the prepares. `StartViewHeader::validate`
/// refuses `commit > op`, and the dispatcher turns that refusal into a panic,
/// so the announcement clamps the way `DoViewChange` already does.
#[test]
fn given_a_commit_point_above_the_head_when_answering_a_probe_should_clamp_it() {
    let consensus = primary_with_suffix(7, 5);
    consensus.advance_commit_max(9);
    assert!(consensus.commit_max() > consensus.sequencer().current_sequence());

    let actions = consensus.handle_request_start_view(PlaneKind::Metadata, &probe(0));

    let [VsrAction::SendStartView { op, commit, .. }] = &actions[..] else {
        panic!("expected one StartView: {actions:?}");
    };
    assert!(
        commit <= op,
        "announced commit {commit} exceeds head {op}, which StartViewHeader::validate \
         rejects and the dispatcher panics on"
    );
}
/// A primary that relinquished leadership probes its own view, so it has no
/// settled log to publish and answers no probe.
#[test]
fn given_a_primary_that_probes_its_view_when_probed_should_not_answer() {
    let consensus = primary_with_suffix(7, 5);
    consensus.begin_view_probe();

    assert!(
        consensus
            .handle_request_start_view(PlaneKind::Metadata, &probe(0))
            .is_empty()
    );
}

/// A voter whose view is above the primary's refuses every `StartView` below
/// it, so its probe moves the group. A prober that is the primary of its own
/// view is probing, so it cannot lead that view, and the group goes one view
/// further.
#[test]
fn given_a_probe_from_the_primary_of_a_newer_view_should_move_the_group_past_that_view() {
    const PROBED_VIEW: u32 = 4;
    let consensus = primary_with_suffix(7, 5);
    assert_eq!(consensus.primary_index(PROBED_VIEW), PROBER);

    let _: Vec<VsrAction> =
        consensus.handle_request_start_view(PlaneKind::Metadata, &probe(PROBED_VIEW));

    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::ViewChange, PROBED_VIEW + 1),
        "replica {PROBER} probes view {PROBED_VIEW}, which it would lead"
    );
}

/// A probe of another configuration names a member index of another roster,
/// so it cannot move the group, whatever view it carries.
#[test]
fn given_a_probe_of_another_configuration_from_a_newer_view_should_answer_without_moving_the_group()
{
    let consensus = primary_with_suffix(7, 5);
    consensus.configuration_epoch.set(2);
    let mut older = probe(2);
    older.configuration_epoch = 1;

    let actions = consensus.handle_request_start_view(PlaneKind::Metadata, &older);

    assert!(
        matches!(&actions[..], [VsrAction::SendStartView { view: 0, .. }]),
        "{actions:?}"
    );
    assert_eq!((consensus.status(), consensus.view()), (Status::Normal, 0));
}

/// A learner pull, which a voter of an older configuration also sends, gets
/// the `StartView` of the current view and never moves the group.
#[test]
fn given_a_learner_pull_from_a_newer_view_should_answer_without_moving_the_group() {
    let consensus = primary_with_suffix(7, 5);

    let answer = consensus.learner_start_view(&probe(2));

    assert!(
        matches!(answer, Some(VsrAction::SendStartView { view: 0, .. })),
        "{answer:?}"
    );
    assert_eq!((consensus.status(), consensus.view()), (Status::Normal, 0));
}
