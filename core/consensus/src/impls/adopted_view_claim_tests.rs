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

//! An adopted claim must retain its announced head and exact identity across
//! elections and recovery. A body certificate alone does not preserve them;
//! advertising the adopted view with the shorter WAL head loses committed ops.
//!
//! A backup that already applied an op must refuse a `StartView` naming a
//! different prepare there: adopting it would hide the loss.

#![expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::test_bus::{NoopBus, make_start_view};
use crate::view_change_quorum::{
    DvcSuffix, StoredDvc, dvc_iter, dvc_quorum_array_empty, dvc_record,
};
use crate::vsr_timeout::TimeoutKind;
use crate::{
    HistoryRecovery, LocalPipeline, MergeOutcome, RecoveryReply, RepairEvidence, ViewChangeReason,
    merge_dvc_quorum,
};
use iggy_binary_protocol::{DoViewChangeHeader, StartViewChangeHeader, StartViewHeader};
use server_common::sharding::METADATA_GROUP;

/// The view the cluster committed `HEAD` in.
const OLD_VIEW: u32 = 10;
/// The view whose `StartView` announced `HEAD` to the backup.
const ADOPTED_VIEW: u32 = 11;
const ADOPTED_VIEW_PRIMARY: u8 = 2;
const BACKUP: u8 = 0;
/// The view-10 primary, which committed `HEAD` and then restarted.
const OLD_PRIMARY: u8 = 1;
/// Committed in `OLD_VIEW`; the backup never receives its body.
const HEAD: u64 = 26;
/// The view whose primary-elect the backup becomes.
const MERGED_VIEW: u32 = ADOPTED_VIEW + 1;
/// Every group but metadata's runs the partition rules.
const PARTITION_GROUP: u64 = 0;

/// Hash-chained metadata prepare headers for ops `1..=HEAD`, indexed by op.
fn history() -> Vec<PrepareHeader> {
    history_in(METADATA_GROUP)
}

/// [`history`] in `group`.
fn history_in(group: u64) -> Vec<PrepareHeader> {
    let mut headers = vec![PrepareHeader::default()];
    for op in 1..=HEAD {
        let mut header = PrepareHeader {
            command: Command::Prepare,
            cluster: 1,
            group,
            timestamp: op,
            operation: Operation::CreateStream,
            size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
            op,
            commit: op - 1,
            parent: headers[usize::try_from(op - 1).unwrap()].checksum,
            view: OLD_VIEW,
            ..PrepareHeader::default()
        };
        header.checksum = header.identity_checksum();
        headers.push(header);
    }
    headers
}

fn at(history: &[PrepareHeader], op: u64) -> PrepareHeader {
    history[usize::try_from(op).unwrap()]
}

/// A suffix for `low..=high` holding every body, high-to-low.
fn held(history: &[PrepareHeader], low: u64, high: u64) -> DvcSuffix {
    let headers: Vec<PrepareHeader> = (low..=high).rev().map(|op| at(history, op)).collect();
    let present = (1u128 << headers.len()) - 1;
    DvcSuffix::new(headers, 0, present)
}

fn plane_of(group: u64) -> PlaneKind {
    if group == METADATA_GROUP {
        PlaneKind::Metadata
    } else {
        PlaneKind::Partitions
    }
}

/// A metadata backup in normal status at `OLD_VIEW` whose journal ends at `head`.
fn backup_at(log_view: u32, view: u32, head: u64, commit: u64) -> VsrConsensus<NoopBus> {
    backup_in(METADATA_GROUP, log_view, view, head, commit)
}

/// [`backup_at`] in `group`.
fn backup_in(
    group: u64,
    log_view: u32,
    view: u32,
    head: u64,
    commit: u64,
) -> VsrConsensus<NoopBus> {
    backup_with(LocalPipeline::new(), group, log_view, view, head, commit)
}

/// [`backup_in`] with `pipeline`.
fn backup_with(
    pipeline: LocalPipeline,
    group: u64,
    log_view: u32,
    view: u32,
    head: u64,
    commit: u64,
) -> VsrConsensus<NoopBus> {
    let mut consensus = VsrConsensus::new(1, BACKUP, 3, group, NoopBus, pipeline);
    consensus.restore_view(ViewRestore {
        durable_view: Some((view, log_view)),
        view_fallback: None,
        seed_view: None,
    });
    // A partition binds its history in the partition journal instead.
    if group == METADATA_GROUP {
        consensus.restore_history(
            HistoryRecovery::Certified {
                view: log_view,
                truncate_from: None,
            },
            (head, 0),
            None,
        );
    }
    consensus.init_as_backup();
    consensus.sequencer().set_sequence(head);
    consensus.restore_commit_state(commit, commit);
    consensus
}

/// Adopt the view-11 `StartView` (head `HEAD`, commit `HEAD - 1`) in the group
/// of `history`, with the journal still ending at op 23.
fn adopt_unrepaired(history: &[PrepareHeader]) -> VsrConsensus<NoopBus> {
    let group = at(history, HEAD).group;
    let backup = backup_in(group, OLD_VIEW, OLD_VIEW, 23, 22);
    let suffix = [at(history, HEAD), at(history, HEAD - 1)];
    let start_view = make_start_view(ADOPTED_VIEW, HEAD, HEAD - 1, ADOPTED_VIEW_PRIMARY, 0);
    let original = *start_view.header();
    let start_view = start_view.transmute_header(|_, header: &mut StartViewHeader| {
        *header = StartViewHeader { group, ..original };
    });
    backup.handle_start_view(
        plane_of(group),
        start_view.header(),
        bytemuck::cast_slice(&suffix),
    );
    assert_eq!(backup.log_view(), ADOPTED_VIEW);
    assert!(
        backup.view_log_unproven(),
        "the journal does not hold the head yet"
    );
    backup
}

fn dvc_of(consensus: &VsrConsensus<NoopBus>) -> StoredDvc {
    let VsrAction::SendDoViewChange {
        log_view,
        op,
        commit,
        suffix,
        log_scanned,
        ..
    } = consensus.build_do_view_change(BACKUP)
    else {
        unreachable!("build_do_view_change builds a DoViewChange");
    };
    StoredDvc {
        replica: consensus.replica(),
        log_view,
        op,
        commit,
        suffix,
        untrusted_log: false,
        log_scanned,
    }
}

/// The view-10 primary after its restart: `HEAD` journaled, commit point one
/// below it because nothing it journaled stamps the commit of `HEAD`.
fn old_primary(history: &[PrepareHeader]) -> StoredDvc {
    StoredDvc {
        replica: OLD_PRIMARY,
        log_view: OLD_VIEW,
        op: HEAD,
        commit: HEAD - 1,
        suffix: held(history, HEAD - 1, HEAD),
        untrusted_log: false,
        log_scanned: true,
    }
}

fn merged_head(consensus: &VsrConsensus<NoopBus>, senders: [StoredDvc; 2]) -> u64 {
    let mut quorum = dvc_quorum_array_empty();
    for dvc in senders {
        assert!(dvc_record(&mut quorum, dvc));
    }
    match merge_dvc_quorum(&quorum, consensus.merge_quorums()) {
        MergeOutcome::Ready(merged) => merged.op_head,
        outcome @ (MergeOutcome::AwaitingQuorum
        | MergeOutcome::AwaitingRepair { .. }
        | MergeOutcome::Deadlocked { .. }) => {
            panic!("the quorum holds every body it needs, got {outcome:?}")
        }
    }
}

#[test]
fn given_an_unrepaired_start_view_head_when_the_backup_restarts_should_keep_the_committed_head() {
    let history = history();
    let adopted = adopt_unrepaired(&history);
    // Persisted before any view-scoped send, so this is what survives the crash.
    let durable = adopted.vsr_state(0, 0);

    // Repair reached op 25 before the crash; op 26 never arrived.
    let claimed_view = durable.history_certificate().unwrap().view;
    let restarted = backup_at(claimed_view, durable.view, HEAD - 1, HEAD - 2);
    restarted.restore_adopted_view(durable.adopted_view.as_ref());
    restarted.resume_adopted_view();
    restarted.fence_view_log(HEAD, 0);
    let adopted_headers = restarted.adopted_view_log().unwrap().headers;
    restarted.set_local_dvc_suffix(DvcSuffix::new(adopted_headers, 0, 0b10));
    assert_eq!(restarted.sequencer().current_sequence(), HEAD);
    assert_eq!(restarted.log_view_claim(), ADOPTED_VIEW);

    assert_eq!(
        merged_head(&restarted, [dvc_of(&restarted), old_primary(&history)]),
        HEAD,
        "the restarted backup claimed log_view {} with head {}, so the merge never \
         scanned op {HEAD}, which view {OLD_VIEW} committed",
        durable.log_view,
        HEAD - 1,
    );
}

/// A partition WAL can name the adopted view below its head: an install to a
/// checkpoint and a fenced view window both certify only the prefix they hold.
#[test]
fn given_a_wal_certified_below_the_adopted_head_when_the_backup_restarts_should_keep_the_committed_head()
 {
    let history = history_in(PARTITION_GROUP);
    let adopted = adopt_unrepaired(&history);
    let durable = adopted.vsr_state(0, 0);

    let restarted = backup_in(
        PARTITION_GROUP,
        ADOPTED_VIEW,
        durable.view,
        HEAD - 1,
        HEAD - 2,
    );
    restarted.restore_adopted_view(durable.adopted_view.as_ref());
    restarted.resume_adopted_view();
    restarted.fence_view_log(HEAD, 0);
    let adopted_headers = restarted.adopted_view_log().unwrap().headers;
    restarted.set_local_dvc_suffix(DvcSuffix::new(adopted_headers, 0, 0b10));
    assert_eq!(restarted.sequencer().current_sequence(), HEAD);
    assert!(restarted.view_log_unproven());

    assert_eq!(
        merged_head(&restarted, [dvc_of(&restarted), old_primary(&history)]),
        HEAD,
        "the merge must keep op {HEAD}, which view {OLD_VIEW} committed"
    );
}

/// A state transfer wipes the journal and installs what a primary of the view
/// committed. Parked `StartView` headers above the checkpoint still wait for
/// their bodies. A checkpoint above the adopted head leaves none to wait for.
#[test]
fn given_an_adopted_start_view_when_a_checkpoint_passes_its_head_should_drop_the_parked_log_and_settle_the_proof()
 {
    const PASSED: u64 = HEAD + 3;
    let history = history_in(PARTITION_GROUP);
    let backup = adopt_unrepaired(&history);

    for checkpoint in [HEAD - 2, HEAD] {
        backup.install_checkpoint(checkpoint, None);
        assert_eq!(
            backup.with_pending_view_log(|pending| pending.op_head),
            Some(HEAD),
            "the checkpoint at op {checkpoint} does not pass the adopted head"
        );
        assert!(backup.view_log_unproven());
        assert_eq!(backup.sequencer().current_sequence(), HEAD);
    }

    backup.install_checkpoint(PASSED, None);
    assert_eq!(
        backup.with_pending_view_log(|pending| pending.op_head),
        None,
        "the checkpoint at op {PASSED} holds every op of the adopted log, and the parked \
         head still names an op below the commit point {}",
        backup.commit_min(),
    );
    assert!(
        !backup.view_log_unproven(),
        "nothing of the adopted log is left to prove above the checkpoint"
    );
    assert_eq!(backup.sequencer().current_sequence(), PASSED);
    assert_eq!(backup.log_view_claim(), ADOPTED_VIEW);
}

/// Live prepares of the adopted view can lift the head above the op where the
/// checkpoint lands. The install wipes them and keeps the head.
#[test]
fn given_a_head_above_the_checkpoint_when_the_checkpoint_passes_the_adopted_head_should_settle_the_proof_and_keep_the_head()
 {
    const LIVE_HEAD: u64 = HEAD + 4;
    const CHECKPOINT: u64 = HEAD + 2;
    let history = history_in(PARTITION_GROUP);
    let backup = adopt_unrepaired(&history);
    backup.sequencer().set_sequence(LIVE_HEAD);

    backup.install_checkpoint(CHECKPOINT, None);

    assert!(
        !backup.view_log_is_pending(),
        "the parked log still ends at op {HEAD}, below the checkpoint at op {CHECKPOINT}"
    );
    assert!(
        !backup.view_log_unproven(),
        "the proof stayed open for head {LIVE_HEAD} with no parked log, so no repaired \
         prepare can become the header that proof starts from"
    );
    assert_eq!(backup.sequencer().current_sequence(), LIVE_HEAD);
}

/// A primary-elect keeps the merge it parked when a checkpoint passes the
/// merged head. Starting the view from it would stamp ops the replica already
/// applied, so the elect forfeits the view instead.
#[test]
fn given_a_primary_elect_when_a_checkpoint_passes_its_merged_head_should_forfeit_the_view() {
    const PASSED: u64 = HEAD + 3;
    let history = history_in(PARTITION_GROUP);
    let plane = plane_of(PARTITION_GROUP);
    let elect = adopt_unrepaired(&history);
    // What the plane's reconcile does once the journal matches the parked headers.
    elect.settle_view_log_proof();
    elect.enter_view_change(
        plane,
        MERGED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    let peer = StoredDvc {
        replica: OLD_PRIMARY,
        log_view: ADOPTED_VIEW,
        op: HEAD,
        commit: HEAD - 1,
        suffix: held(&history, HEAD - 1, HEAD),
        untrusted_log: false,
        log_scanned: true,
    };
    for dvc in [dvc_of(&elect), peer] {
        assert!(elect.record_dvc(dvc));
    }
    assert!(elect.complete_view_change_as_primary(plane).is_empty());
    assert!(elect.is_primary_elect());
    assert!(
        elect.view_log_unproven(),
        "the merge is proven already, so the install has no open proof to settle"
    );

    elect.install_checkpoint(PASSED, None);

    assert_eq!(
        elect.with_pending_view_log(|pending| pending.op_head),
        Some(HEAD),
        "the checkpoint at op {PASSED} dropped the merge that view {MERGED_VIEW} starts from"
    );
    assert!(elect.is_primary_elect());
    assert!(elect.view_log_unproven());

    let actions = elect.start_pending_view(plane);
    assert!(
        matches!(
            actions.first(),
            Some(VsrAction::SendStartViewChange { view, .. }) if *view == MERGED_VIEW + 1
        ),
        "view {MERGED_VIEW} must not start below the checkpoint: {actions:?}"
    );
    assert!(!elect.is_primary_elect());
    assert_ne!(elect.status(), Status::Normal);
    assert_eq!(elect.commit_min(), PASSED);
}

/// A backup that probes behind a newer view without a restart keeps the ops
/// it acknowledged in its own view.
#[test]
fn given_a_live_backup_probing_behind_a_newer_view_when_a_stale_start_view_of_its_view_arrives_should_keep_its_head()
 {
    const ACKED_HEAD: u64 = 10;
    const COMMIT: u64 = 5;
    let backup = backup_at(OLD_VIEW, OLD_VIEW, ACKED_HEAD, COMMIT);
    backup.set_incarnation(0xbeef);
    backup.observe_newer_view(OLD_VIEW + 1);
    backup.handle_normal_heartbeat_timeout(PlaneKind::Metadata, false);
    assert_eq!(backup.status(), Status::Recovering);

    // The primary of the view sent it before it prepared op 6.
    let stale = make_start_view(OLD_VIEW, COMMIT, COMMIT, OLD_PRIMARY, 0);
    backup.handle_start_view(PlaneKind::Metadata, stale.header(), &[]);
    assert_eq!(
        backup.sequencer().current_sequence(),
        ACKED_HEAD,
        "a StartView sent earlier in view {OLD_VIEW} rewound the acknowledged head"
    );
}

/// A restarted replica whose own durable view is above every answer to its
/// probe accepts a `StartView` of that view only when it echoes this boot's
/// incarnation.
#[test]
fn given_a_replica_bound_at_its_own_view_when_an_unsolicited_start_view_of_that_view_arrives_should_keep_its_head()
 {
    const ACKED_HEAD: u64 = 3;
    const COMMIT: u64 = 2;
    let mut restarted =
        VsrConsensus::new(1, BACKUP, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    restarted.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    restarted.restore_history(
        HistoryRecovery::Certified {
            view: OLD_VIEW,
            truncate_from: None,
        },
        (ACKED_HEAD, 0),
        None,
    );
    restarted.sequencer().set_sequence(ACKED_HEAD);
    restarted.restore_commit_state(COMMIT, COMMIT);
    restarted.set_incarnation(0x1234);
    restarted.require_recovery_view();
    // Both other voters answer from a view below this replica's own view.
    for member in [OLD_PRIMARY, ADOPTED_VIEW_PRIMARY] {
        restarted.record_recovery_view(RecoveryReply {
            member,
            view: 0,
            trusted: true,
            history: CopyHistory::Recorded,
            unserved: false,
            retired: 0,
        });
    }
    assert!(!restarted.awaits_recovery_view());
    assert_eq!(restarted.view(), OLD_VIEW);

    // The primary of the view sent it before this replica restarted.
    let stale = make_start_view(OLD_VIEW, COMMIT, COMMIT, OLD_PRIMARY, 0);
    restarted.handle_start_view(PlaneKind::Metadata, stale.header(), &[]);
    assert_eq!(
        restarted.sequencer().current_sequence(),
        ACKED_HEAD,
        "a StartView of view {OLD_VIEW} sent before the restart truncated op {ACKED_HEAD}"
    );
}

/// A `StartView` of `ADOPTED_VIEW` with an empty log, in the partition group.
fn empty_partition_view() -> Message<StartViewHeader> {
    let start_view = make_start_view(ADOPTED_VIEW, 0, 0, ADOPTED_VIEW_PRIMARY, 0);
    let original = *start_view.header();
    start_view.transmute_header(|_, header: &mut StartViewHeader| {
        *header = StartViewHeader {
            group: PARTITION_GROUP,
            ..original
        };
    })
}

/// Under `replicated` durability a view change can drop an op with every
/// copy of it. A backup that heard of its commit and never held the op
/// adopts the view and forgets the commit.
#[test]
fn given_a_backup_that_knows_a_lost_commit_when_the_view_starts_below_it_should_adopt_the_view() {
    let plane = PlaneKind::Partitions;
    let knower = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, 0, 0);
    knower.set_recovered_log_complete(false);
    knower.advance_commit_max(1);
    knower.enter_view_change(
        plane,
        ADOPTED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );

    knower.handle_start_view(plane, empty_partition_view().header(), &[]);
    assert_eq!(
        knower.status(),
        Status::Normal,
        "no replica holds op 1 any more, so refusing the view keeps the backup out"
    );
    assert_eq!(
        knower.commit_max(),
        0,
        "a commit the view lost must not apply the op that reuses its number"
    );
}

/// A copy that lost its files took its head from a view it adopted without
/// the ops, and waits for a transfer. A later view that ends below that head
/// drops nothing the copy holds, so the copy adopts it.
#[test]
fn given_a_copy_that_waits_for_a_transfer_when_the_view_starts_below_its_adopted_head_should_adopt_the_view()
 {
    const ADOPTED_HEAD: u64 = 1;
    let plane = PlaneKind::Partitions;
    let copy = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, ADOPTED_HEAD, 0);
    copy.set_recovered_log_complete(false);
    copy.advance_commit_max(ADOPTED_HEAD);
    copy.begin_state_transfer_await();
    copy.enter_view_change(
        plane,
        ADOPTED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );

    copy.handle_start_view(plane, empty_partition_view().header(), &[]);
    assert_eq!(
        copy.status(),
        Status::Normal,
        "the copy refused the only live view for op {ADOPTED_HEAD}, which it never held"
    );
    assert_eq!(copy.commit_max(), 0);
}

/// A late `StartView` of the log's own view can end below a commit that came
/// later in that view. It names no lost op, so it must not lower the commit
/// point, even while the log is unproven.
#[test]
fn given_an_unproven_log_when_a_late_start_view_of_its_view_ends_below_a_known_commit_should_keep_the_commit()
 {
    const HELD: u64 = 1;
    let plane = PlaneKind::Partitions;
    let knower = backup_in(PARTITION_GROUP, ADOPTED_VIEW, ADOPTED_VIEW, HELD, HELD);
    knower.set_recovered_log_complete(false);
    knower.advance_commit_max(HELD + 1);
    knower.view_log_unproven.set(true);
    let late = make_start_view(ADOPTED_VIEW, HELD, HELD, ADOPTED_VIEW_PRIMARY, 0);
    let original = *late.header();
    let late = late.transmute_header(|_, header: &mut StartViewHeader| {
        *header = StartViewHeader {
            group: PARTITION_GROUP,
            ..original
        };
    });

    let _: Vec<VsrAction> = knower.handle_start_view(plane, late.header(), &[]);

    assert_eq!(
        knower.commit_max(),
        HELD + 1,
        "a StartView of view {ADOPTED_VIEW} cannot drop an op that view committed"
    );
}

/// Where every acknowledged prepare survives a restart, no valid view change
/// starts below a known commit, so the backup refuses the view.
#[test]
fn given_complete_logs_when_the_view_starts_below_a_known_commit_should_refuse_it() {
    let plane = PlaneKind::Partitions;
    let knower = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, 0, 0);
    knower.advance_commit_max(1);
    knower.enter_view_change(
        plane,
        ADOPTED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );

    knower.handle_start_view(plane, empty_partition_view().header(), &[]);
    assert_eq!(knower.status(), Status::ViewChange);
    assert_eq!(knower.commit_max(), 1);
}

/// A `StartView` can install another log at the head and commit point this
/// backup already holds, with the journal untouched. The snapshot of the old
/// log still matches those numbers, and the next vote would present the old
/// head under the adopted view, where the merge reads it as canonical.
#[test]
fn given_a_snapshot_when_a_start_view_replaces_the_head_at_the_same_numbers_should_drop_it() {
    let history = history();
    let backup = backup_at(OLD_VIEW, OLD_VIEW, HEAD, HEAD - 1);
    backup.set_local_dvc_suffix(held(&history, HEAD - 1, HEAD));
    assert!(!backup.local_dvc_suffix_stale());

    let mut replaced = PrepareHeader {
        timestamp: at(&history, HEAD).timestamp + 1,
        view: ADOPTED_VIEW,
        ..at(&history, HEAD)
    };
    replaced.checksum = replaced.identity_checksum();
    let start_view = make_start_view(ADOPTED_VIEW, HEAD, HEAD - 1, ADOPTED_VIEW_PRIMARY, 0);
    backup.handle_start_view(
        PlaneKind::Metadata,
        start_view.header(),
        bytemuck::cast_slice(&[replaced, at(&history, HEAD - 1)]),
    );
    assert_eq!(backup.log_view(), ADOPTED_VIEW);

    assert!(
        backup.local_dvc_suffix_stale(),
        "the snapshot of the replaced log still reads as fresh"
    );
    assert!(
        dvc_of(&backup)
            .suffix
            .headers()
            .iter()
            .all(|header| header.checksum != at(&history, HEAD).checksum),
        "the vote presents the replaced head under view {ADOPTED_VIEW}"
    );
}

#[test]
fn given_a_deadlocked_merge_when_adopting_a_later_view_should_clear_the_deadlock() {
    let candidate = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, HEAD, HEAD);
    let plane = PlaneKind::Partitions;
    candidate.enter_view_change(
        plane,
        MERGED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    for replica in 0..candidate.replica_count() {
        assert!(candidate.record_dvc(StoredDvc {
            replica,
            log_view: OLD_VIEW,
            op: HEAD,
            commit: HEAD,
            suffix: DvcSuffix::new(vec![crate::dvc_blank(HEAD)], 0, 0),
            untrusted_log: false,
            log_scanned: true,
        }));
    }
    candidate.complete_view_change_as_primary(plane);
    assert!(candidate.merge_deadlocked());

    let view = MERGED_VIEW + 1;
    let header = StartViewHeader {
        group: PARTITION_GROUP,
        ..*make_start_view(view, HEAD, HEAD, candidate.primary_index(view), 0).header()
    };
    let history = history_in(PARTITION_GROUP);
    candidate.handle_start_view(plane, &header, bytemuck::bytes_of(&at(&history, HEAD)));
    assert_eq!(candidate.status(), Status::Normal);
    assert!(!candidate.merge_deadlocked());
    candidate.enter_view_change(plane, view + 1, ViewChangeReason::ReceivedStartViewChange);
    assert!(!candidate.merge_deadlocked());
}

/// A commit number can reach a backup before its prepare does, and a vote
/// reports a commit only up to the head of its sender. When the replicas
/// that held the op lost it, the merge ends below a commit that this replica
/// knows. As primary it could never apply up to that `commit_max`, and a
/// primary takes no request before it does.
#[test]
fn given_a_known_commit_above_the_merged_head_when_the_merge_decides_should_not_lead_the_view() {
    const LOST: u64 = HEAD;
    let history = history_in(PARTITION_GROUP);
    let plane = plane_of(PARTITION_GROUP);
    let candidate = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, LOST - 1, LOST - 1);
    candidate.set_local_dvc_suffix(held(&history, LOST - 2, LOST - 1));
    // A heartbeat of the old primary that overtook the prepare.
    candidate.advance_commit_max(LOST);
    candidate.enter_view_change(
        plane,
        MERGED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    let restarted_without_the_op = StoredDvc {
        replica: OLD_PRIMARY,
        log_view: OLD_VIEW,
        op: LOST - 1,
        commit: LOST - 2,
        suffix: held(&history, LOST - 2, LOST - 1),
        untrusted_log: false,
        log_scanned: true,
    };
    let vote = dvc_of(&candidate);
    assert_eq!(
        (vote.op, vote.commit),
        (LOST - 1, LOST - 1),
        "the vote cannot name the commit of op {LOST}"
    );
    for dvc in [vote, restarted_without_the_op] {
        assert!(candidate.record_dvc(dvc));
    }

    assert!(candidate.complete_view_change_as_primary(plane).is_empty());

    assert!(
        !candidate.view_log_is_pending(),
        "the replica parked a log that ends at op {}, below op {LOST} that it knows as \
         committed",
        LOST - 1
    );
    assert!(!candidate.is_primary_elect());
    assert_eq!(candidate.status(), Status::ViewChange);
    assert_eq!(candidate.commit_max(), LOST);
}

#[test]
fn given_repaired_adopted_bodies_when_restoring_should_keep_the_older_certificate_binding() {
    const CERTIFIED_HEAD: u64 = HEAD - 3;
    let history = history();
    let adopted = adopt_unrepaired(&history);
    let certificate = HistoryCertificate::new(
        OLD_VIEW,
        CERTIFIED_HEAD,
        at(&history, CERTIFIED_HEAD).checksum,
    );
    let durable = adopted
        .vsr_state(0, 0)
        .with_history_certificate(Some(certificate));
    let recovery = HistoryRecovery::new(Some(&durable), false, history.iter().copied());
    let restarted = backup_at(OLD_VIEW, durable.view, HEAD - 1, HEAD - 2);
    restarted.restore_history(
        recovery,
        (HEAD - 1, at(&history, HEAD - 1).checksum),
        Some(&durable),
    );
    restarted.restore_adopted_view(durable.adopted_view.as_ref());
    restarted.resume_adopted_view();
    assert_eq!(
        restarted.vsr_state(0, 0).history_certificate(),
        Some(certificate)
    );
    assert!(restarted.view_log_unproven());
    assert!(!restarted.history_certified());
}

#[test]
fn given_an_unrepaired_start_view_head_when_a_view_change_drops_the_parked_headers_should_keep_the_committed_head()
 {
    let history = history();
    let backup = adopt_unrepaired(&history);
    // Reconcile found op 26 missing; repair brought ops 24 and 25.
    backup.fence_view_log(HEAD, 0);
    backup.enter_view_change(
        PlaneKind::Metadata,
        ADOPTED_VIEW + 1,
        ViewChangeReason::NormalHeartbeatTimeout,
    );
    assert!(backup.pending_view_log().is_none());
    // The accepted header distinguishes a missing body from a truncated op.
    backup.set_local_dvc_suffix(DvcSuffix::new(
        backup.adopted_view_log().unwrap().headers,
        0,
        0b10,
    ));

    assert_eq!(
        merged_head(&backup, [dvc_of(&backup), old_primary(&history)]),
        HEAD,
        "the backup nacked op {HEAD} as a canonical sender of view {ADOPTED_VIEW}, so the \
         view-{OLD_VIEW} primary's copy counted as a second nack",
    );
}

#[test]
fn given_a_restart_as_primary_of_the_recovered_view_when_the_adopted_log_is_proven_should_not_start_the_view()
 {
    const RECOVERED_VIEW: u32 = ADOPTED_VIEW + 1;
    // Acked `COMMITTED` in `ADOPTED_VIEW`, then never learned its commit.
    const PEER: u8 = 1;
    const COMMITTED: u64 = HEAD + 1;
    let history = history();
    let backup = adopt_unrepaired(&history);
    assert!(backup.is_primary_for_view(RECOVERED_VIEW));

    // The view-11 primary committed op 27 with the peer's ack and crashed.
    let mut committed = at(&history, HEAD);
    committed.op = COMMITTED;
    committed.view = ADOPTED_VIEW;
    committed.parent = at(&history, HEAD).checksum;
    committed.commit = HEAD;
    committed.timestamp = COMMITTED;
    committed.checksum = committed.identity_checksum();
    let peer = StoredDvc {
        replica: PEER,
        log_view: ADOPTED_VIEW,
        op: COMMITTED,
        commit: HEAD,
        suffix: DvcSuffix::new(vec![committed, at(&history, HEAD)], 0, 0b11),
        untrusted_log: false,
        log_scanned: true,
    };
    backup.enter_view_change(
        PlaneKind::Metadata,
        RECOVERED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    for dvc in [dvc_of(&backup), peer] {
        assert!(backup.record_dvc(dvc));
    }
    assert!(
        backup
            .complete_view_change_as_primary(PlaneKind::Metadata)
            .is_empty()
    );
    assert_eq!(
        backup.pending_view_log().map(|merged| merged.op_head),
        Some(COMMITTED)
    );
    assert!(backup.is_primary_elect());

    // Repair brought ops 24 to 26 before the crash. The view never started.
    let durable = backup.vsr_state(0, 0);
    let restarted = backup_at(
        durable.history_certificate().unwrap().view,
        durable.view,
        HEAD,
        HEAD - 1,
    );
    restarted.begin_view_probe();
    restarted.restore_adopted_view(durable.adopted_view.as_ref());
    restarted.resume_adopted_view();
    assert_eq!(
        restarted.with_pending_view_log(|merged| merged.op_head),
        Some(HEAD),
        "the restart did not park the view-{ADOPTED_VIEW} log, so nothing below tests the gate"
    );
    // What the plane's reconcile does once the journal matches the parked headers.
    restarted.settle_view_log_proof();
    assert!(
        !restarted.is_primary_elect(),
        "the planes would drive repair and the view start from the adopted log"
    );

    let actions = restarted.start_pending_view(PlaneKind::Metadata);
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendStartView { .. })),
        "the restarted replica announced view {RECOVERED_VIEW} from the view-{ADOPTED_VIEW} \
         log with no DoViewChange quorum, so its peer adopts head {HEAD} and drops op \
         {COMMITTED}, which view {ADOPTED_VIEW} committed",
    );
    assert_eq!(restarted.status(), Status::Recovering);
}

/// The `MERGED_VIEW` primary-elect once its journal holds the merge of its own
/// and the view-10 primary's logs, in the group of `history`. The view has
/// not started.
fn proven_merge_elect(history: &[PrepareHeader]) -> VsrConsensus<NoopBus> {
    let plane = plane_of(at(history, HEAD).group);
    let backup = adopt_unrepaired(history);
    // What the plane's reconcile does once the journal matches the parked headers.
    backup.settle_view_log_proof();
    assert!(
        !backup.view_log_merged(),
        "a backup proves the log its log_view names"
    );
    backup.enter_view_change(
        plane,
        MERGED_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    let peer = StoredDvc {
        replica: OLD_PRIMARY,
        log_view: ADOPTED_VIEW,
        op: HEAD,
        commit: HEAD - 1,
        suffix: held(history, HEAD - 1, HEAD),
        untrusted_log: false,
        log_scanned: true,
    };
    for dvc in [dvc_of(&backup), peer] {
        assert!(backup.record_dvc(dvc));
    }
    assert!(backup.complete_view_change_as_primary(plane).is_empty());
    assert!(backup.is_primary_elect());
    backup.settle_view_log_proof();
    assert!(backup.view_log_merged());
    backup
}

#[test]
fn given_a_proven_merge_when_the_elect_is_superseded_should_unprove_only_an_uncertified_partition_merge()
 {
    const SUPERSEDING_VIEW: u32 = MERGED_VIEW + 1;
    let partition = proven_merge_elect(&history_in(PARTITION_GROUP));
    // What the partition reconcile reports once the merge cleared the WAL certificate.
    partition.note_uncertified_merge();
    partition.enter_view_change(
        PlaneKind::Partitions,
        SUPERSEDING_VIEW,
        ViewChangeReason::ReceivedStartViewChange,
    );
    assert!(!partition.is_primary_elect());
    assert!(!partition.view_log_merged());
    assert!(
        partition.view_log_unproven(),
        "log_view {ADOPTED_VIEW} would name a journal that holds the view-{MERGED_VIEW} merge"
    );
    assert_eq!(partition.log_view_claim(), ADOPTED_VIEW);
    assert_eq!(
        partition.view_log_unproven_range(),
        partition.commit_min() + 1..=u64::MAX
    );
    assert_eq!(
        partition.view_log_repair_op(),
        None,
        "the proven merge has no gap to repair"
    );

    // A partition whose WAL still certifies log_view votes with its merged
    // journal, as a restart from that WAL restores it. Metadata claims through
    // its history certificate, whatever the WAL reports.
    for (group, uncertified) in [(PARTITION_GROUP, false), (METADATA_GROUP, true)] {
        let elect = proven_merge_elect(&history_in(group));
        if uncertified {
            elect.note_uncertified_merge();
        }
        elect.enter_view_change(
            plane_of(group),
            SUPERSEDING_VIEW,
            ViewChangeReason::ReceivedStartViewChange,
        );
        assert!(!elect.is_primary_elect());
        assert!(elect.view_log_merged(), "group {group}");
        assert!(!elect.view_log_unproven(), "group {group}");
        assert!(elect.view_log_unproven_range().is_empty(), "group {group}");
    }

    for group in [PARTITION_GROUP, METADATA_GROUP] {
        let started = proven_merge_elect(&history_in(group));
        started.start_pending_view(plane_of(group));
        assert_eq!(started.log_view(), MERGED_VIEW);
        assert!(!started.view_log_merged());
    }
}

/// A node configured shallower than its peers cannot rebuild a merged log
/// with more ops in flight than its pipeline holds, so it refuses the view.
#[test]
fn given_a_merged_log_when_its_in_flight_ops_fill_the_pipeline_should_lead_only_up_to_the_depth() {
    const IN_FLIGHT: u64 = 2;
    // The primary prepared the head before op `HEAD - 1` committed, so no
    // header stamps a commit above `HEAD - IN_FLIGHT`.
    let mut history = history();
    let head = &mut history[usize::try_from(HEAD).unwrap()];
    head.commit = HEAD - IN_FLIGHT;
    head.checksum = head.identity_checksum();
    for (depth, leads) in [(2, true), (1, false)] {
        let elect = backup_with(
            LocalPipeline::with_capacities(depth, 1),
            METADATA_GROUP,
            OLD_VIEW,
            OLD_VIEW,
            HEAD,
            HEAD - IN_FLIGHT,
        );
        elect.set_local_dvc_suffix(held(&history, HEAD - IN_FLIGHT, HEAD));
        elect.enter_view_change(
            PlaneKind::Metadata,
            MERGED_VIEW,
            ViewChangeReason::ReceivedStartViewChange,
        );
        let peer = StoredDvc {
            commit: HEAD - IN_FLIGHT,
            suffix: held(&history, HEAD - IN_FLIGHT, HEAD),
            ..old_primary(&history)
        };
        for dvc in [dvc_of(&elect), peer] {
            assert!(elect.record_dvc(dvc));
        }

        assert!(
            elect
                .complete_view_change_as_primary(PlaneKind::Metadata)
                .is_empty()
        );

        assert_eq!(
            elect
                .pending_view_log()
                .map(|merged| merged.op_head - merged.commit_max),
            leads.then_some(IN_FLIGHT),
            "depth {depth}"
        );
        assert_eq!(elect.is_primary_elect(), leads, "depth {depth}");
    }
}

/// Once the merge decided the view's log, a later `DoViewChange` is only
/// recorded: the vote lands, and the decided log stays parked, even when the
/// late vote knows a higher commit point.
#[test]
fn given_a_decided_merge_when_a_late_do_view_change_arrives_should_keep_the_parked_log() {
    const HEADER_LEN: usize = size_of::<DoViewChangeHeader>();
    let history = history();
    let elect = proven_merge_elect(&history);
    let parked = elect.pending_view_log();
    let recorded_commit = |replica: &VsrConsensus<NoopBus>| {
        dvc_iter(&replica.dvc_quorum())
            .find(|dvc| dvc.replica == ADOPTED_VIEW_PRIMARY)
            .map(|dvc| dvc.commit)
    };
    assert_ne!(recorded_commit(&elect), Some(HEAD));
    let suffix = held(&history, HEAD - 1, HEAD);
    let mut late = Message::<DoViewChangeHeader>::new(HEADER_LEN + suffix.encoded_len())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.size = u32::try_from(HEADER_LEN + suffix.encoded_len()).unwrap();
            header.replica = ADOPTED_VIEW_PRIMARY;
            header.view = MERGED_VIEW;
            header.log_view = ADOPTED_VIEW;
            header.op = HEAD;
            header.commit = HEAD;
            header.group = METADATA_GROUP;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.nack_bitset = suffix.nack_bitset();
            header.present_bitset = suffix.present_bitset();
        });
    suffix.encode_into(&mut late.as_mut_slice()[HEADER_LEN..]);

    let actions = elect.handle_do_view_change(
        PlaneKind::Metadata,
        late.header(),
        &late.as_slice()[HEADER_LEN..],
    );

    assert!(actions.is_empty(), "{actions:?}");
    assert_eq!(
        recorded_commit(&elect),
        Some(HEAD),
        "the late vote is recorded"
    );
    assert!(elect.is_primary_elect());
    assert_eq!(elect.pending_view_log(), parked);
}

/// Prepare retransmission runs exactly while ops are in flight: a view started
/// from a log this replica already applied arms none.
#[test]
fn given_a_starting_view_when_its_merged_log_is_applied_should_arm_no_retransmission() {
    for (applied, retransmits) in [(HEAD - 1, true), (HEAD, false)] {
        let elect = proven_merge_elect(&history());
        elect.advance_commit_max(applied);
        while elect.commit_min() < applied {
            elect.advance_commit_min(elect.commit_min() + 1);
        }

        let _: Vec<VsrAction> = elect.start_pending_view(PlaneKind::Metadata);

        assert_eq!(elect.status(), Status::Normal, "applied {applied}");
        assert_eq!(
            elect.timeouts.borrow().is_ticking(TimeoutKind::Prepare),
            retransmits,
            "applied {applied}"
        );
    }
}

#[test]
fn given_a_merged_view_when_it_starts_or_is_superseded_should_free_the_dvc_table() {
    for group in [PARTITION_GROUP, METADATA_GROUP] {
        let started = proven_merge_elect(&history_in(group));
        assert!(started.do_view_change_from_all_replicas.borrow().is_some());
        started.start_pending_view(plane_of(group));
        assert!(
            started.do_view_change_from_all_replicas.borrow().is_none(),
            "group {group}: a started view must not hold the DVC table"
        );

        let superseded = proven_merge_elect(&history_in(group));
        superseded.enter_view_change(
            plane_of(group),
            MERGED_VIEW + 1,
            ViewChangeReason::ReceivedStartViewChange,
        );
        assert!(
            superseded
                .do_view_change_from_all_replicas
                .borrow()
                .is_none(),
            "group {group}: a superseded view change must not hold the DVC table"
        );
    }
}

#[test]
fn given_an_uncertified_partition_merge_when_a_start_view_change_supersedes_it_should_vote_with_the_snapshot_taken_before()
 {
    const SUPERSEDING_VIEW: u32 = MERGED_VIEW + 1;
    let elect = proven_merge_elect(&history_in(PARTITION_GROUP));
    assert!(
        elect.view_log_unproven_range().is_empty() && elect.adopted_view_log().is_none(),
        "a merge that kept the WAL certificate offers its journal in the snapshot"
    );
    elect.note_uncertified_merge();
    // The shard reads both to snapshot the suffix this replica will vote with.
    assert_eq!(
        elect.view_log_unproven_range(),
        elect.commit_min() + 1..=u64::MAX,
        "the snapshot must not offer the merge under log_view {ADOPTED_VIEW}"
    );
    let stitched = elect
        .adopted_view_log()
        .expect("the snapshot must stitch the adopted log, as once superseded")
        .headers;
    elect.set_local_dvc_suffix(DvcSuffix::new(stitched.clone(), 0, 0));

    let start_view_change = Message::<StartViewChangeHeader>::new(
        size_of::<StartViewChangeHeader>(),
    )
    .transmute_header(|_, header: &mut StartViewChangeHeader| {
        header.command = Command::StartViewChange;
        header.cluster = 1;
        header.replica = OLD_PRIMARY;
        header.view = SUPERSEDING_VIEW;
        header.group = PARTITION_GROUP;
        header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
        header.seal();
    });
    let actions = elect.handle_start_view_change(PlaneKind::Partitions, start_view_change.header());

    let vote = actions.iter().find_map(|action| match action {
        VsrAction::SendDoViewChange {
            view: SUPERSEDING_VIEW,
            log_view,
            suffix,
            ..
        } => Some((*log_view, suffix.headers().to_vec())),
        VsrAction::SendStartViewChange { .. }
        | VsrAction::SendDoViewChange { .. }
        | VsrAction::SendRequestStartView { .. }
        | VsrAction::SendStartView { .. }
        | VsrAction::SendPrepareOk { .. }
        | VsrAction::RetransmitPrepares { .. }
        | VsrAction::RetryLocalWrite { .. }
        | VsrAction::RebuildPipeline { .. }
        | VsrAction::CommitJournal
        | VsrAction::SendCommit { .. }
        | VsrAction::SendCommitReply { .. }
        | VsrAction::SendRecoveryChallenge { .. } => None,
    });
    assert_eq!(
        vote,
        Some((ADOPTED_VIEW, stitched)),
        "an empty suffix from a canonical sender lets every lower log_view copy count as a nack"
    );
}

#[test]
fn given_an_unrepaired_start_view_head_when_the_proof_settles_should_persist_the_adopted_log_view()
{
    let history = history();
    let backup = adopt_unrepaired(&history);
    assert_eq!(
        backup.vsr_state(0, 0).history_certificate().unwrap().view,
        OLD_VIEW,
        "the superblock must not record a view whose log the journal does not hold"
    );
    let durable = backup.vsr_state(0, 0);
    backup.mark_superblock_durable(durable.view, durable.log_view);
    backup.mark_adopted_view_durable(durable.adopted_view.as_ref());
    assert!(!backup.needs_superblock_persist());

    backup.settle_view_log_proof();
    backup.certify_view_log(HEAD, at(&history, HEAD).checksum);
    assert!(
        backup.needs_superblock_persist(),
        "the proven view must reach the superblock before the next view-scoped send"
    );
    assert_eq!(
        backup.vsr_state(0, 0).history_certificate().unwrap().view,
        ADOPTED_VIEW
    );
}

/// A backup that applied every op through `HEAD` receives the view-11
/// `StartView` with `suffix` as its log at `HEAD`.
fn offer_applied_backup(
    history: &[PrepareHeader],
    suffix: PrepareHeader,
) -> (VsrConsensus<NoopBus>, Option<Vec<VsrAction>>) {
    let backup = backup_at(OLD_VIEW, OLD_VIEW, HEAD, HEAD);
    let outcome = backup.handle_start_view_guarded(
        PlaneKind::Metadata,
        make_start_view(ADOPTED_VIEW, HEAD, HEAD, ADOPTED_VIEW_PRIMARY, 0).header(),
        bytemuck::bytes_of(&suffix),
        |op| (op <= HEAD).then(|| at(history, op)),
    );
    (backup, outcome)
}

#[test]
fn given_a_start_view_that_contradicts_an_applied_op_when_adopting_should_refuse_it() {
    let history = history();
    let mut forged = at(&history, HEAD);
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();

    let (backup, outcome) = offer_applied_backup(&history, forged);

    assert!(
        outcome.is_none(),
        "a log naming another prepare at applied op {HEAD} must be refused, not adopted"
    );
    assert_eq!(
        (
            backup.view(),
            backup.log_view(),
            backup.sequencer().current_sequence()
        ),
        (OLD_VIEW, OLD_VIEW, HEAD),
        "a refused StartView changes nothing"
    );
    assert_eq!(backup.applied_log_contradictions(), 1);
}

#[test]
fn given_a_start_view_that_matches_the_applied_ops_when_adopting_should_adopt_it() {
    let history = history();

    let (backup, outcome) = offer_applied_backup(&history, at(&history, HEAD));

    assert!(outcome.is_some());
    assert_eq!(backup.view(), ADOPTED_VIEW);
    assert_eq!(backup.applied_log_contradictions(), 0);
}

#[test]
fn given_a_contradicting_start_view_when_redelivered_should_report_it_once_per_view() {
    let history = history();
    let mut forged = at(&history, HEAD);
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();
    let (backup, _) = offer_applied_backup(&history, forged);
    let offer = |view| {
        backup.handle_start_view_guarded(
            PlaneKind::Metadata,
            make_start_view(view, HEAD, HEAD, backup.primary_index(view), 0).header(),
            bytemuck::bytes_of(&forged),
            |op| (op <= HEAD).then(|| at(&history, op)),
        )
    };

    assert!(offer(ADOPTED_VIEW).is_none(), "a redelivery is refused too");
    assert_eq!(
        backup.applied_log_contradictions(),
        1,
        "a redelivered StartView must not be reported again"
    );
    let next_view = (ADOPTED_VIEW + 1..=ADOPTED_VIEW + u32::from(backup.replica_count()))
        .find(|view| backup.primary_index(*view) != BACKUP)
        .expect("primaryship rotates through every replica");
    assert!(offer(next_view).is_none());
    assert_eq!(
        backup.applied_log_contradictions(),
        2,
        "a contradiction in a newer view is reported"
    );
}
/// Adopting a newer view's `StartView` acks the uncommitted ops it names,
/// `commit + 1..=op`, to the new primary, and acks nothing when the view has
/// nothing uncommitted.
#[test]
fn given_an_adopted_start_view_when_it_holds_uncommitted_ops_should_ack_exactly_those() {
    let history = history();
    for (commit, acked) in [(HEAD - 2, Some((HEAD - 1, HEAD))), (HEAD, None)] {
        let backup = backup_at(OLD_VIEW, OLD_VIEW, HEAD - 3, HEAD - 3);
        let suffix: Vec<PrepareHeader> = (commit..=HEAD).rev().map(|op| at(&history, op)).collect();

        let actions = backup.handle_start_view(
            PlaneKind::Metadata,
            make_start_view(ADOPTED_VIEW, HEAD, commit, ADOPTED_VIEW_PRIMARY, 0).header(),
            bytemuck::cast_slice(&suffix),
        );

        assert_eq!(backup.view(), ADOPTED_VIEW);
        let sent: Vec<_> = actions
            .iter()
            .filter_map(|action| match action {
                VsrAction::SendPrepareOk {
                    view,
                    from_op,
                    to_op,
                    target,
                    ..
                } => Some((*view, *from_op, *to_op, *target)),
                VsrAction::SendStartViewChange { .. }
                | VsrAction::SendDoViewChange { .. }
                | VsrAction::SendRequestStartView { .. }
                | VsrAction::SendStartView { .. }
                | VsrAction::RetransmitPrepares { .. }
                | VsrAction::RetryLocalWrite { .. }
                | VsrAction::RebuildPipeline { .. }
                | VsrAction::CommitJournal
                | VsrAction::SendCommit { .. }
                | VsrAction::SendCommitReply { .. }
                | VsrAction::SendRecoveryChallenge { .. } => None,
            })
            .collect();
        assert_eq!(
            sent,
            acked
                .map(|(from_op, to_op)| (ADOPTED_VIEW, from_op, to_op, ADOPTED_VIEW_PRIMARY))
                .into_iter()
                .collect::<Vec<_>>(),
            "commit {commit}"
        );
    }
}

/// A late `StartView` of the view a normal backup already holds only moves its
/// commit point: re-adopting it would cut the head back to the announced one.
#[test]
fn given_a_late_start_view_of_the_held_view_when_handled_should_keep_the_head_and_move_only_the_commit()
 {
    const ANNOUNCED: u64 = HEAD - 2;
    for (commit, applies) in [(HEAD - 3, false), (HEAD - 2, true)] {
        let backup = backup_at(OLD_VIEW, OLD_VIEW, HEAD, HEAD - 3);
        let start_view = make_start_view(
            OLD_VIEW,
            ANNOUNCED,
            commit,
            backup.primary_index(OLD_VIEW),
            0,
        );

        let actions = backup.handle_start_view(PlaneKind::Metadata, start_view.header(), &[]);

        assert_eq!(
            matches!(actions[..], [VsrAction::CommitJournal]),
            applies,
            "commit {commit}: {actions:?}"
        );
        assert_eq!(actions.is_empty(), !applies, "commit {commit}: {actions:?}");
        assert_eq!(backup.sequencer().current_sequence(), HEAD);
        assert_eq!(backup.commit_max(), commit);
        assert!(!backup.view_log_unproven());
    }
}

/// Each newer view's first contradiction is counted once, and the metric
/// takes only what it has not taken yet.
#[test]
fn given_counted_contradictions_when_taken_should_hand_over_each_only_once() {
    let history = history();
    let mut forged = at(&history, HEAD);
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();
    let (backup, _) = offer_applied_backup(&history, forged);
    let offer = |view: u32| {
        backup.handle_start_view_guarded(
            PlaneKind::Metadata,
            make_start_view(view, HEAD, HEAD, backup.primary_index(view), 0).header(),
            bytemuck::bytes_of(&forged),
            |op| (op <= HEAD).then(|| at(&history, op)),
        )
    };
    let next_view = |after: u32| {
        (after + 1..=after + u32::from(backup.replica_count()))
            .find(|view| backup.primary_index(*view) != BACKUP)
            .expect("primaryship rotates through every replica")
    };
    let second = next_view(ADOPTED_VIEW);
    assert!(offer(second).is_none());

    assert_eq!(backup.take_applied_log_contradictions(), 2);
    assert_eq!(backup.take_applied_log_contradictions(), 0);
    assert!(offer(next_view(second)).is_none());
    assert_eq!(backup.take_applied_log_contradictions(), 1);
    assert_eq!(backup.applied_log_contradictions(), 3);
}

/// The accepted `StartView` vouches for the prepares it names and for no
/// other prepare at those ops.
#[test]
fn given_an_adopted_start_view_when_asked_should_vouch_only_for_the_named_prepares() {
    let history = history();
    let mut forged = at(&history, HEAD);
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();

    assert!(
        !backup_at(OLD_VIEW, OLD_VIEW, HEAD, HEAD).adopted_view_vouches_for(&at(&history, HEAD))
    );
    let adopted = adopt_unrepaired(&history);
    assert!(adopted.adopted_view_vouches_for(&at(&history, HEAD)));
    assert!(!adopted.adopted_view_vouches_for(&forged));
}

/// The proof walks the ops above the commit point up to the head the
/// parked log announces, and nothing past it or below the commit point.
#[test]
fn given_an_unproven_adopted_log_when_asked_should_cover_only_the_ops_the_proof_walks() {
    let history = history();
    let backup = adopt_unrepaired(&history);
    let commit_min = backup.commit_min();

    for (op, covered) in [
        (commit_min, false),
        (commit_min + 1, true),
        (HEAD, true),
        (HEAD + 1, false),
    ] {
        assert_eq!(backup.view_log_proof_covers(op), covered, "op {op}");
    }
}

/// A repair proven against the view fills the head the `StartView` announced
/// without a header, and nothing at another op.
#[test]
fn given_a_start_view_without_headers_when_a_proven_repair_arrives_should_record_only_its_head() {
    let history = history();
    let backup = backup_at(OLD_VIEW, OLD_VIEW, 23, 22);
    backup.handle_start_view(
        PlaneKind::Metadata,
        make_start_view(ADOPTED_VIEW, HEAD, HEAD - 1, ADOPTED_VIEW_PRIMARY, 0).header(),
        &[],
    );
    let parked = || backup.with_pending_view_log(|pending| pending.headers.clone());
    assert_eq!(parked(), Some(Vec::new()));

    backup.note_repaired_view_header(at(&history, HEAD - 1), RepairEvidence::Proven);
    assert_eq!(
        parked(),
        Some(Vec::new()),
        "op {} is not the head",
        HEAD - 1
    );
    backup.note_repaired_view_header(at(&history, HEAD), RepairEvidence::Proven);
    assert_eq!(parked(), Some(vec![at(&history, HEAD)]));
}

/// A partition persists the last view it proved while a later one is
/// unproven. Fencing a gap keeps that claim, and once the proof settles,
/// resuming the adopted view finds nothing left to prove.
#[test]
fn given_an_unproven_partition_log_when_a_gap_is_fenced_and_the_proof_settles_should_claim_the_proven_view()
 {
    let backup = adopt_unrepaired(&history_in(PARTITION_GROUP));
    backup.fence_view_log(HEAD, 0);
    assert_eq!(backup.vsr_state(0, 0).log_view, OLD_VIEW);

    backup.settle_view_log_proof();
    backup.resume_adopted_view();
    assert!(!backup.view_log_unproven());
    assert_eq!(backup.vsr_state(0, 0).log_view, ADOPTED_VIEW);
}

/// A WAL certified in the view the record adopted is the adopted log, so the
/// certificate binds the recovered head, not the record's older binding.
#[test]
fn given_a_certificate_of_the_adopted_view_when_restoring_should_bind_the_recovered_head() {
    const RECORDED_HEAD: u64 = HEAD - 3;
    let history = history();
    let durable = adopt_unrepaired(&history)
        .vsr_state(0, 0)
        .with_history_certificate(Some(HistoryCertificate::new(
            ADOPTED_VIEW,
            RECORDED_HEAD,
            at(&history, RECORDED_HEAD).checksum,
        )));
    let restarted = backup_at(ADOPTED_VIEW, ADOPTED_VIEW, HEAD, HEAD - 1);

    restarted.restore_history(
        HistoryRecovery::Certified {
            view: ADOPTED_VIEW,
            truncate_from: None,
        },
        (HEAD, at(&history, HEAD).checksum),
        Some(&durable),
    );

    assert_eq!(
        restarted.history_certificate(),
        Some(HistoryCertificate::new(
            ADOPTED_VIEW,
            HEAD,
            at(&history, HEAD).checksum
        ))
    );
}

/// Metadata claims the view its certificate proves, a partition the view
/// its proven log names.
#[test]
fn given_a_proven_log_when_claiming_should_name_the_view_each_plane_proves() {
    let partition = backup_in(PARTITION_GROUP, OLD_VIEW, OLD_VIEW, HEAD, HEAD);
    assert_eq!(partition.log_view_claim(), OLD_VIEW);

    let metadata = backup_at(OLD_VIEW, OLD_VIEW, HEAD, HEAD);
    metadata.set_log_view(ADOPTED_VIEW);
    assert_eq!(metadata.log_view_claim(), OLD_VIEW);
}
