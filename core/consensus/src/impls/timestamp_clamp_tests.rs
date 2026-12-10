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

//! Pin the monotonic-floor contract: a new primary must never stamp a
//! prepare below timestamps already in the replicated log, even when its
//! wall clock lags the predecessor's.

#![expect(
    unused_results,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::{LocalPipeline, ViewChangeReason};
use iggy_binary_protocol::{CommitEntry, StartViewHeader};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};

use crate::test_bus::{NoopBus, make_commit, make_start_view, make_start_view_change};
use aligned_vec::{AVec, ConstAlign};

#[test]
fn observed_log_timestamp_floors_new_primary_stamps() {
    let lagging_clock = ConsensusClock::new(Rc::new(FixedClock(1_000)));
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        1,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        lagging_clock,
    );

    // Predecessor primary (fast wall clock) committed up to T=50_000;
    // this replica ingests that head via replication / rebuild.
    consensus.observe_prepare_timestamp(50_000);

    let stamped = consensus.next_monotonic_timestamp();
    assert!(
        stamped > 50_000,
        "stamp {stamped} regressed below the observed log head"
    );

    // Own stamps stay strictly monotonic on top of the lifted floor.
    let second = consensus.next_monotonic_timestamp();
    assert!(second > stamped);

    // Observing an OLDER timestamp never rewinds the floor.
    consensus.observe_prepare_timestamp(10);
    assert!(consensus.next_monotonic_timestamp() > second);
}

#[test]
fn wall_clock_ahead_of_log_still_wins() {
    let leading_clock = ConsensusClock::new(Rc::new(FixedClock(100_000)));
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        1,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        leading_clock,
    );
    consensus.observe_prepare_timestamp(50_000);
    assert_eq!(
        consensus.next_monotonic_timestamp(),
        100_000,
        "a clock ahead of the log must stamp real time, not floor + 1"
    );
}

#[test]
fn given_recovering_replica_when_start_view_incarnation_foreign_should_ignore() {
    // A StartView addressed to a PREVIOUS incarnation, still in flight when the
    // replica crashed, must be ignored after restart, while the reply echoing
    // the CURRENT incarnation is adopted. Otherwise the replica could act in a
    // view it will not remember after another crash.
    const CURRENT: u128 = 0xB;
    const STALE: u128 = 0xA;

    // Replica 0 of 3, recovered at view 1 with head op 5, still Recovering
    // (probing). The primary for view 1 is replica 1 (view % replica_count),
    // and commit_max stays 0 so the committed-prefix guard does not fire.
    let mut consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.set_incarnation(CURRENT);
    consensus.set_view(1);
    consensus.sequencer().set_sequence(5);
    assert_eq!(consensus.status(), Status::Recovering);

    // Same view, head behind ours, foreign incarnation: ignored.
    let stale = make_start_view(1, 4, 4, 1, STALE);
    assert!(
        consensus
            .handle_start_view(PlaneKind::Metadata, stale.header(), &[])
            .is_empty(),
        "a StartView echoing a previous incarnation must be ignored while recovering"
    );
    assert_eq!(
        consensus.status(),
        Status::Recovering,
        "an ignored StartView must not transition status"
    );
    assert_eq!(
        consensus.view(),
        1,
        "an ignored StartView must not change the view"
    );

    // Same view and head but echoing our current incarnation: adopted, since
    // the match proves the reply post-dates our restart.
    let fresh = make_start_view(1, 4, 4, 1, CURRENT);
    assert!(
        !consensus
            .handle_start_view(PlaneKind::Metadata, fresh.header(), &[])
            .is_empty(),
        "a StartView echoing our current incarnation must be adopted"
    );
    assert_eq!(
        consensus.status(),
        Status::Normal,
        "adopting a StartView transitions to Normal"
    );
}

#[test]
fn given_partition_operation_when_projecting_should_seal_controls_but_not_batches() {
    // A partition produce prepare already carries a
    // verified `batch_checksum` over the same bytes, so a second full-payload hash
    // is pure cost on the produce path, and it would describe bytes that never reach
    // the journal: `stamp_prepare_for_persistence` rewrites the command header
    // inside the sealed region. `0` is the designed "nothing to verify" sentinel, so
    // a durable partition journal skips verification rather than reading every entry
    // as corrupt.
    let seal = |namespace: u64, operation: Operation| -> u128 {
        // Fixed clock: `project` stamps the prepare timestamp, and Miri covers this
        // crate, where a real clock read is an unsupported syscall.
        let consensus = VsrConsensus::with_clock(
            1,
            0,
            1,
            namespace,
            NoopBus,
            LocalPipeline::new(),
            ConsensusClock::new(Rc::new(FixedClock(100_000))),
        );
        let header_size = size_of::<RoutedRequestHeader>();
        let body = b"produce payload";
        let mut msg = Message::<RoutedRequestHeader>::new(header_size + body.len());
        msg.as_mut_slice()[header_size..].copy_from_slice(body);
        let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes are a valid RoutedRequestHeader");
        header.command = Command::Request;
        header.client = 1;
        header.request = 1;
        header.operation = operation;
        header.size = u32::try_from(header_size + body.len()).expect("fits u32");
        msg.project(&consensus).header().checksum_body
    };

    assert_ne!(
        seal(METADATA_GROUP, Operation::CreateStream),
        0,
        "a metadata prepare must be sealed: the WAL scan verifies it after a crash"
    );
    assert_ne!(seal(1, Operation::InstallConsumerGroupOwner), 0);
    assert_ne!(seal(1, Operation::TransitionPartitionHistory), 0);
    assert_eq!(
        seal(1, Operation::SendMessages),
        0,
        "a produce body checksum stays zero because persistence rewrites the body; \
         its prepare header identity is still sealed"
    );
}

#[test]
fn given_committed_prefix_when_start_view_head_behind_wal_should_preserve_commits() {
    const RESTORED_VIEW: u32 = 7;
    const CHECKPOINT: u64 = 100;
    const COMMIT: u64 = 105;
    const WAL_HEAD: u64 = 120;
    for checkpoint in [COMMIT, CHECKPOINT] {
        for view in [RESTORED_VIEW, RESTORED_VIEW + 1] {
            let mut consensus = VsrConsensus::with_clock(
                1,
                0,
                3,
                METADATA_GROUP,
                NoopBus,
                LocalPipeline::new(),
                ConsensusClock::system(),
            );
            consensus.set_view(RESTORED_VIEW);
            consensus.set_log_view(RESTORED_VIEW);
            consensus.restore_commit_state(checkpoint, COMMIT);
            consensus.sequencer().set_sequence(WAL_HEAD);
            consensus.init_as_backup();
            consensus.begin_view_probe();
            let primary = u8::try_from(view % 3).unwrap();

            assert!(
                consensus
                    .handle_start_view(
                        PlaneKind::Metadata,
                        make_start_view(view, COMMIT - 1, COMMIT - 1, primary, 0).header(),
                        &[],
                    )
                    .is_empty(),
                "StartView in view {view} must preserve commit {COMMIT} above checkpoint {checkpoint}",
            );
            assert_eq!(consensus.view(), RESTORED_VIEW);
            assert_eq!(consensus.sequencer().current_sequence(), WAL_HEAD);
            assert_eq!(consensus.commit_min(), checkpoint);
            assert_eq!(consensus.commit_max(), COMMIT);
            assert_eq!(consensus.status(), Status::Recovering);

            assert!(
                !consensus
                    .handle_start_view(
                        PlaneKind::Metadata,
                        make_start_view(view, COMMIT, COMMIT, primary, 0).header(),
                        &[],
                    )
                    .is_empty(),
                "StartView in view {view} may discard an uncommitted WAL suffix",
            );
            assert_eq!(consensus.view(), view);
            assert_eq!(consensus.sequencer().current_sequence(), COMMIT);
            assert_eq!(consensus.commit_min(), checkpoint);
            assert_eq!(consensus.commit_max(), COMMIT);
            assert_eq!(consensus.status(), Status::Normal);
        }
    }
}

#[test]
fn given_normal_backup_when_same_view_start_view_is_behind_head_should_keep_acked_ops() {
    const VIEW: u32 = 4;
    const ADOPTED_HEAD: u64 = 20;
    const COMMIT: u64 = 22;
    const STALE_HEAD: u64 = 23;
    const HEAD: u64 = 25;
    let primary = u8::try_from(VIEW % 3).unwrap();
    // Both probers go Normal on the first StartView, while another of the same
    // view can still be in flight.
    for probing_from_view_change in [false, true] {
        let mut consensus = VsrConsensus::with_clock(
            1,
            0,
            3,
            METADATA_GROUP,
            NoopBus,
            LocalPipeline::new(),
            ConsensusClock::system(),
        );
        if probing_from_view_change {
            consensus.enter_view_change(
                PlaneKind::Metadata,
                VIEW,
                ViewChangeReason::NormalHeartbeatTimeout,
            );
        } else {
            consensus.set_view(VIEW);
            consensus.begin_view_probe();
        }
        let start_view = |op, commit| make_start_view(VIEW, op, commit, primary, 0);
        assert!(
            !consensus
                .handle_start_view(
                    PlaneKind::Metadata,
                    start_view(ADOPTED_HEAD, ADOPTED_HEAD).header(),
                    &[],
                )
                .is_empty()
        );
        assert!(consensus.view_log_unproven());
        consensus.settle_view_log_proof();
        // Journaled and acked above the adopted head, as `on_replicate` does.
        consensus.sequencer().set_sequence(HEAD);
        consensus.advance_commit_max(COMMIT);

        for op in [STALE_HEAD, HEAD] {
            assert!(
                consensus
                    .handle_start_view(
                        PlaneKind::Metadata,
                        start_view(op, ADOPTED_HEAD).header(),
                        &[],
                    )
                    .is_empty(),
                "StartView at op {op} must not be re-adopted at head {HEAD}: the plane \
                 would truncate the acked ops above it",
            );
            assert_eq!(consensus.sequencer().current_sequence(), HEAD);
            assert_eq!(consensus.commit_max(), COMMIT);
            assert_eq!(consensus.view(), VIEW);
            assert_eq!(consensus.status(), Status::Normal);
        }

        for commit in [STALE_HEAD, HEAD] {
            let actions = consensus.handle_start_view(
                PlaneKind::Metadata,
                start_view(commit, commit).header(),
                &[],
            );
            assert!(
                matches!(actions.as_slice(), [VsrAction::CommitJournal]),
                "a duplicate StartView with a newer commit must apply it without adopting its head"
            );
            assert_eq!(consensus.commit_max(), commit);
            assert!(!consensus.view_log_unproven());
            assert_eq!(consensus.sequencer().current_sequence(), HEAD);
            assert_eq!(consensus.view(), VIEW);
            assert_eq!(consensus.status(), Status::Normal);
        }

        assert!(
            !consensus
                .handle_start_view(
                    PlaneKind::Metadata,
                    start_view(HEAD + 1, HEAD).header(),
                    &[]
                )
                .is_empty(),
            "a backup behind the primary must still adopt its head",
        );
        assert_eq!(consensus.sequencer().current_sequence(), HEAD + 1);
        assert!(!consensus.view_log_unproven());
    }
}

#[test]
fn given_unproven_same_view_when_commit_and_start_view_arrive_should_refresh_proof() {
    const VIEW: u32 = 4;
    const HEAD: u64 = 8;
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    let primary = u8::try_from(VIEW % 3).unwrap();
    let start = make_start_view(VIEW, HEAD, 0, primary, 0);
    consensus.handle_start_view(PlaneKind::Metadata, start.header(), &[]);
    consensus.fence_view_log(HEAD - 1, HEAD - 1);
    let commit = CommitEntry {
        commit: HEAD,
        ..make_commit(VIEW, primary, 1)
    };
    assert!(matches!(
        consensus.handle_commit(&commit),
        CommitOutcome::Advanced
    ));
    assert_eq!(consensus.commit_max(), HEAD);
    assert_eq!(consensus.commit_min(), 0);
    assert!(consensus.view_log_unproven());
    let mut canonical = PrepareHeader {
        command: Command::Prepare,
        cluster: 1,
        group: METADATA_GROUP,
        operation: Operation::CreateStream,
        size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
        op: HEAD,
        ..PrepareHeader::default()
    };
    canonical.checksum = canonical.identity_checksum();

    let actions = consensus.handle_start_view(
        PlaneKind::Metadata,
        make_start_view(VIEW, HEAD, HEAD, primary, 0).header(),
        bytemuck::bytes_of(&canonical),
    );

    assert!(!actions.is_empty());
    assert_eq!(
        consensus.pending_view_log().unwrap().headers,
        vec![canonical]
    );
    assert!(consensus.view_log_unproven());
    assert!(!consensus.view_log_entry_proven(1));
    assert_eq!(consensus.commit_min(), 0);
}

/// A state-transfer install jumps `commit_min` past the op a view-log fence
/// named. Peers answer a repair for that op with `RangeEvicted` at an op the
/// receiver already applied, and the proof re-runs only once no repair op is
/// named, so the receiver withholds acks for good. Here the floor lands on the
/// missing op itself, the boundary the test below steps over.
#[test]
fn given_fenced_missing_op_when_transfer_floor_covers_it_should_stop_naming_it() {
    const MISSING: u64 = 5;
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.fence_view_log(MISSING, MISSING);
    assert_eq!(consensus.view_log_repair_op(), Some(MISSING));

    consensus.set_commit_floor(MISSING);
    assert_eq!(
        consensus.view_log_repair_op(),
        None,
        "an op at the commit floor is applied, so no repair can still need it"
    );
    assert!(
        consensus.view_log_unproven(),
        "the floor jump proves nothing above it; the proof has to re-run"
    );
}

/// A state-transfer install jumps `commit_min` past the op the view-log proof
/// was fetching. Kept, that op opens every tail repair below the peers'
/// retained floor: they answer `RangeEvicted`, the requester reads that as a
/// peer behind it, and the session rotates between replicas forever.
#[test]
fn given_fenced_view_log_when_commit_floor_covers_missing_op_should_rederive_proof() {
    const VIEW: u32 = 4;
    const HEAD: u64 = 51;
    const FLOOR: u64 = 46;
    let fenced_backup = |missing: u64| {
        let consensus = VsrConsensus::with_clock(
            1,
            0,
            3,
            METADATA_GROUP,
            NoopBus,
            LocalPipeline::new(),
            ConsensusClock::system(),
        );
        let primary = u8::try_from(VIEW % 3).unwrap();
        consensus.handle_start_view(
            PlaneKind::Metadata,
            make_start_view(VIEW, HEAD, HEAD - 1, primary, 0).header(),
            &[],
        );
        consensus.fence_view_log(missing, 0);
        consensus
    };

    let covered = fenced_backup(FLOOR - 1);
    covered.set_commit_floor(FLOOR);
    assert_eq!(
        covered.view_log_repair_op(),
        None,
        "a missing op the floor covers opens repair below every peer's retained floor"
    );
    assert!(
        covered.view_log_unproven(),
        "the ops above the floor still need proving against the view"
    );
    assert!(!covered.view_log_entry_proven(FLOOR + 1));

    let above = fenced_backup(FLOOR + 1);
    above.set_commit_floor(FLOOR);
    assert_eq!(
        above.view_log_repair_op(),
        Some(FLOOR + 1),
        "a missing op above the floor is still the one to fetch"
    );
}

/// A bridged proof vouches for every held entry, so the partition commit walk
/// applies the missing body once a live retransmit fills it, while the fence
/// still names that op. Named, it opens every repair at an op the peers may
/// have evicted, and the shard re-runs the proof only once no op is named.
#[test]
fn given_bridged_fence_when_commit_walks_past_missing_op_should_stop_naming_it() {
    const BACKUP: u8 = 1;
    const MISSING: u64 = 5;
    // What `view_log_proof` reports for a body behind a canonical header.
    const BRIDGED_UNPROVEN_THROUGH: u64 = 0;
    let consensus = VsrConsensus::with_clock(
        1,
        BACKUP,
        3,
        IggyNamespace::new(0, 0, 0).inner(),
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.restore_commit_state(MISSING - 1, MISSING);
    consensus.fence_view_log(MISSING, BRIDGED_UNPROVEN_THROUGH);
    assert_eq!(consensus.view_log_repair_op(), Some(MISSING));
    assert!(
        consensus.view_log_entry_proven(MISSING),
        "the commit walk may apply a bridged op as soon as its body arrives"
    );

    consensus.advance_commit_min(MISSING);
    assert_eq!(
        consensus.view_log_repair_op(),
        None,
        "a repair opened at an applied op draws `RangeEvicted` once the peers \
         evict it, and the proof re-runs only once no op is named"
    );
    assert!(consensus.view_log_unproven());
}

#[test]
fn given_unreconciled_start_view_when_head_grows_and_times_out_should_keep_commit_fenced() {
    const VIEW: u32 = 4;
    const FIRST_HEAD: u64 = 20;
    const NEXT_HEAD: u64 = FIRST_HEAD + 1;
    /// The backup other than this replica, which votes with it.
    const PEER: u8 = 2;
    let consensus = VsrConsensus::with_clock(
        1,
        0,
        3,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    let primary = u8::try_from(VIEW % 3).unwrap();

    for head in [FIRST_HEAD, NEXT_HEAD] {
        let start_view = make_start_view(VIEW, head, head, primary, 0);
        assert!(
            !consensus
                .handle_start_view(PlaneKind::Metadata, start_view.header(), &[])
                .is_empty()
        );
        assert!(consensus.view_log_unproven());
        assert_eq!(consensus.commit_max(), head);
    }

    assert!(
        !consensus
            .handle_normal_heartbeat_timeout(PlaneKind::Metadata, false)
            .is_empty()
    );
    let vote = make_start_view_change(VIEW + 1, PEER);
    let _ = consensus.handle_start_view_change(PlaneKind::Metadata, vote.header());
    assert_eq!(consensus.status(), Status::ViewChange);
    assert_eq!(consensus.view(), VIEW + 1);
    assert!(consensus.view_log_unproven());
    assert_eq!(consensus.commit_max(), NEXT_HEAD);

    consensus.settle_view_log_proof();
    assert!(!consensus.view_log_unproven());
}

#[test]
fn given_a_new_adoption_during_a_write_when_the_old_write_completes_should_keep_the_gate_closed() {
    for group in [METADATA_GROUP, IggyNamespace::new(1, 1, 1).inner()] {
        let consensus = VsrConsensus::new(1, 0, 3, group, NoopBus, LocalPipeline::new());
        let start_view = |head| {
            let message = make_start_view(4, head, 0, 1, 0);
            let original = *message.header();
            message.transmute_header(|_, header: &mut StartViewHeader| {
                *header = StartViewHeader { group, ..original };
            })
        };
        consensus.handle_start_view(PlaneKind::Metadata, start_view(2).header(), &[]);
        let first = consensus.vsr_state(0, 0);
        consensus.handle_start_view(PlaneKind::Metadata, start_view(3).header(), &[]);
        consensus.mark_superblock_durable(first.view, first.log_view);
        consensus.mark_history_certificate_durable(first.history_certificate());
        consensus.mark_adopted_view_durable(first.adopted_view.as_ref());
        assert!(consensus.needs_superblock_persist());
        let latest = consensus.vsr_state(0, 0);
        consensus.mark_superblock_durable(latest.view, latest.log_view);
        consensus.mark_history_certificate_durable(latest.history_certificate());
        consensus.mark_adopted_view_durable(latest.adopted_view.as_ref());
        assert!(!consensus.needs_superblock_persist());
        assert_eq!(consensus.adopted_view_head(), Some((4, 3)));
        assert!(consensus.view_log_unproven());
        assert!(!consensus.view_log_entry_proven(3));
    }
}

#[test]
fn given_malformed_start_view_evidence_when_adopting_should_leave_the_old_identity_intact() {
    const BODY_ALIGN: usize = align_of::<PrepareHeader>();
    let consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    let header = make_start_view(4, 2, 0, 1, 0);
    let mut body: AVec<u8, ConstAlign<BODY_ALIGN>> = AVec::new(BODY_ALIGN);
    body.push(0);
    assert!(
        consensus
            .handle_start_view_guarded(PlaneKind::Metadata, header.header(), &body, |_| None)
            .is_none()
    );
    assert_eq!(consensus.view(), 0);
    assert_eq!(consensus.adopted_view_head(), None);
    assert!(!consensus.needs_superblock_persist());
}

/// The split-brain gate's predicate: `view` and `log_view` each independently
/// make the superblock stale, and only a matching `mark_superblock_durable`
/// clears it. The simulator proves the withheld-send behavior end to end; this
/// pins the predicate the dispatch sites and the debug tripwire both read.
#[test]
fn given_view_change_when_needs_superblock_persist_should_track_durability() {
    let mut consensus = VsrConsensus::new(1, 0, 3, METADATA_GROUP, NoopBus, LocalPipeline::new());
    assert!(
        !consensus.needs_superblock_persist(),
        "fresh replica: view == view_durable == 0"
    );

    consensus.set_view(3);
    assert!(
        consensus.needs_superblock_persist(),
        "view advanced but not yet persisted"
    );

    consensus.mark_superblock_durable(consensus.view(), consensus.log_view());
    assert!(
        !consensus.needs_superblock_persist(),
        "marked durable clears the gate"
    );

    consensus.set_log_view(3);
    assert!(
        consensus.needs_superblock_persist(),
        "log_view advanced but not yet persisted"
    );

    consensus.mark_superblock_durable(consensus.view(), consensus.log_view());
    assert!(!consensus.needs_superblock_persist());
}
