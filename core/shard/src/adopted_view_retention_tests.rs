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

//! The view 12 stall of workload-fuzz seed 890 at 45a4ea297. Replica 0
//! adopted the view-11 `StartView` (head 26, commit 26), repaired ops 24 and
//! 25, never received op 26, and was primary-elect of view 12. The view change
//! dropped the parked headers, so its `DoViewChange` reported op 26, its own
//! commit point, as a blank, and a merge with no other report of op 26 could
//! neither keep nor discard it.
//!
//! The retained headers must not stand in for a prepare the replica holds:
//! above its commit point the merge reads a header without a body as a nack.

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::{adopted_view_headers, build_dvc_suffix, refresh_metadata_dvc_suffix};
use crate::test_support::advance_and_tick;
use compio::runtime::Runtime;
use consensus::{
    CLIENTS_TABLE_MAX, ClientTable, Consensus, JoinMode, LocalPipeline, PlaneKind, Project,
    Sequencer, StateTransferStage, TimeoutManager, ViewLogProof, ViewRestore, VsrAction,
    VsrConsensus, encode_prepare_headers, send_prepare_ok, view_log_proof,
};
use iggy_binary_protocol::{
    Command, DoViewChangeHeader, Operation, PrepareHeader, PrepareOkHeader, RoutedRequestHeader,
    StartViewChangeHeader, StartViewHeader, WireEncode, WireName, WireOptions,
};
use iggy_common::variadic;
use journal::prepare_journal::PrepareJournal;
use journal::{Journal, JournalHandle};
use message_bus::IggyMessageBus;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::snapshot::{FillSnapshot, MetadataSnapshot};
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::path::Path;

const CLUSTER: u128 = 1;
const REPLICA_COUNT: u8 = 3;
const BACKUP: u8 = 0;
const OLD_VIEW: u32 = 10;
/// Led by replica 2.
const ADOPTED_VIEW: u32 = 11;
/// Led by `BACKUP`.
const NEXT_VIEW: u32 = 12;
const HEAD: u64 = 26;
/// The backup's journal before the adoption.
const JOURNAL_HEAD: u64 = 23;
/// What repair brought before the view change.
const REPAIRED_HEAD: u64 = 25;
/// The commit point and journal head that the replicas of the stitched view
/// test share.
const COMMON: u64 = HEAD - 2;
/// Committed in `OLD_VIEW` with the ack of replica 2.
const COMMITTED: u64 = HEAD - 1;
/// Replica 0 adopted the `StartView` of this view from replica 2.
const LATER_VIEW: u32 = ADOPTED_VIEW + REPLICA_COUNT as u32;

/// The metadata plane of one replica over a real WAL.
type Metadata = IggyMetadata<
    VsrConsensus,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
>;

/// Hash-chained prepare headers for ops `1..=HEAD`, indexed by op, with the
/// rising timestamps a suffix of more than one entry needs to decode.
fn history() -> Vec<PrepareHeader> {
    history_with_watermark(HEAD)
}

/// [`history`], with the commit of each op above `watermark` held at
/// `watermark`.
fn history_with_watermark(watermark: u64) -> Vec<PrepareHeader> {
    let mut headers = vec![PrepareHeader::default()];
    for op in 1..=HEAD {
        let mut header = PrepareHeader {
            command: Command::Prepare,
            cluster: CLUSTER,
            group: METADATA_GROUP,
            operation: Operation::CreateStream,
            size: u32::try_from(size_of::<PrepareHeader>()).unwrap(),
            op,
            commit: if op <= watermark { op - 1 } else { watermark },
            timestamp: op,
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

/// Keep the adopted identity at this backup's commit point. A proven peer
/// can offer its journaled copy, but an unproven peer holding the same entry
/// may abstain above its own commit point, so this report remains necessary.
#[test]
fn given_an_unrepaired_start_view_head_when_a_view_change_follows_should_keep_reporting_its_header()
{
    let history = history();
    let mut backup = VsrConsensus::new(
        1,
        BACKUP,
        REPLICA_COUNT,
        METADATA_GROUP,
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    backup.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    backup.init_as_backup();
    backup.sequencer().set_sequence(JOURNAL_HEAD);
    backup.restore_commit_state(JOURNAL_HEAD - 1, JOURNAL_HEAD - 1);

    let start_view = Message::<StartViewHeader>::new(size_of::<StartViewHeader>())
        .transmute_header(|_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = 1;
            header.view = ADOPTED_VIEW;
            header.op = HEAD;
            header.commit = HEAD;
            header.replica = backup.primary_index(ADOPTED_VIEW);
            header.group = METADATA_GROUP;
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
        });
    let head = at(&history, HEAD);
    let suffix_body = Message::<PrepareHeader>::new(size_of::<PrepareHeader>())
        .transmute_header(|_, header: &mut PrepareHeader| *header = head);
    backup.handle_start_view(
        PlaneKind::Metadata,
        start_view.header(),
        suffix_body.as_slice(),
    );
    backup.fence_view_log(HEAD, 0);

    let start_view_change = Message::<StartViewChangeHeader>::new(
        size_of::<StartViewChangeHeader>(),
    )
    .transmute_header(|_, header: &mut StartViewChangeHeader| {
        header.command = Command::StartViewChange;
        header.cluster = 1;
        header.view = NEXT_VIEW;
        header.replica = backup.primary_index(ADOPTED_VIEW);
        header.group = METADATA_GROUP;
        header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
    });
    backup.handle_start_view_change(PlaneKind::Metadata, start_view_change.header());
    assert_eq!(backup.view(), NEXT_VIEW);
    assert!(backup.is_primary_for_view(NEXT_VIEW));

    // The snapshot the shard takes for this replica's `DoViewChange`.
    let op = backup.sequencer().current_sequence();
    let adopted = adopted_view_headers(&backup);
    let suffix = build_dvc_suffix(
        backup.commit_max().min(op),
        op,
        |entry_op| (entry_op <= REPAIRED_HEAD).then(|| at(&history, entry_op)),
        adopted.as_ref().map(|log| log.headers.as_slice()),
        backup.view_log_unproven_range(),
    );
    let index = suffix
        .index_of(op, HEAD)
        .expect("the window covers the commit point");
    assert_eq!(
        suffix.valid_header_at(index),
        Some(&head),
        "the view change dropped the adopted header of op {HEAD}, so the primary-elect \
         reports its own commit point blank"
    );
    assert!(!suffix.nacks(index));
}

/// Replica 1 led `OLD_VIEW` and acked `HEAD`, and so did replica 2, so `HEAD`
/// committed. Replica 0 never received it. Replica 2 led `ADOPTED_VIEW`, whose
/// merge kept `HEAD`, and is lost before committing it again. Replica 1 restarted
/// meanwhile: it adopts that view while awaiting a state transfer, which skips
/// the reconcile that proves its journal, and votes with `HEAD` unproven.
#[test]
fn given_a_transferring_replica_that_acked_an_op_when_a_view_change_follows_should_not_nack_it() {
    const RESTARTED: u8 = 1;
    /// Leads `NEXT_VIEW`.
    const LAGGING: u8 = 0;
    let history = history();
    let head = at(&history, HEAD);
    let lagging_head = at(&history, HEAD - 1);
    let journal = |op: u64| (op <= HEAD).then(|| at(&history, op));
    let lagging_journal = |op: u64| (op <= lagging_head.op).then(|| at(&history, op));

    let before_restart = replica(RESTARTED);
    before_restart.init();
    before_restart.sequencer().set_sequence(HEAD);
    assert!(futures::executor::block_on(send_prepare_ok(
        &before_restart,
        &head,
        true
    )));

    let restarted = replica(RESTARTED);
    restarted.join(JoinMode::ProbeAsBackup {
        await_state_transfer: true,
    });
    restarted.sequencer().set_sequence(HEAD);
    // Recovery takes the commit point from the WAL's embedded watermark.
    restarted.restore_commit_state(head.commit, head.commit);

    let lagging = replica(LAGGING);
    lagging.init();
    lagging.sequencer().set_sequence(lagging_head.op);
    lagging.restore_commit_state(lagging_head.commit, lagging_head.commit);

    // The `ADOPTED_VIEW` primary never learned that `HEAD` committed.
    let announce = start_view(
        restarted.primary_index(ADOPTED_VIEW),
        head.commit,
        &[head, lagging_head],
    );
    let body = &announce.as_slice()[size_of::<StartViewHeader>()..];
    restarted.handle_start_view(PlaneKind::Metadata, announce.header(), body);
    lagging.handle_start_view(PlaneKind::Metadata, announce.header(), body);
    assert_eq!(
        restarted.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    assert!(restarted.view_log_unproven());
    // The reconcile the shard runs on adoption when not transferring.
    let pending = lagging
        .pending_view_log()
        .expect("the StartView carried headers");
    let ViewLogProof::Missing {
        op,
        unproven_through,
    } = view_log_proof(
        lagging.commit_min(),
        &pending.headers,
        pending.op_head,
        lagging_journal,
    )
    else {
        panic!("the lagging replica misses op {HEAD} only");
    };
    lagging.fence_view_log(op, unproven_through);

    vote_on_heartbeat_timeout(&restarted, NEXT_VIEW);
    vote_on_heartbeat_timeout(&lagging, NEXT_VIEW);
    refresh_suffix(&restarted, journal);
    refresh_suffix(&lagging, lagging_journal);
    let vote = restarted
        .handle_start_view_change(PlaneKind::Metadata, start_view_change(LAGGING).header())
        .into_iter()
        .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        .expect("the restarted replica votes");
    lagging.handle_start_view_change(PlaneKind::Metadata, start_view_change(RESTARTED).header());
    let message = do_view_change(RESTARTED, &vote);
    lagging.handle_do_view_change(
        PlaneKind::Metadata,
        message.header(),
        &message.as_slice()[size_of::<DoViewChangeHeader>()..],
    );

    assert_eq!(
        lagging.pending_view_body_sources(lagging_head.op),
        [RESTARTED],
        "the restarted replica's vote is in the quorum"
    );
    let merged_head = lagging.pending_view_log().map(|log| log.op_head);
    assert!(
        merged_head.is_none_or(|op_head| op_head >= HEAD),
        "a nack quorum truncated committed op {HEAD}: merged head {merged_head:?}"
    );
    let VsrAction::SendDoViewChange { op, suffix, .. } = &vote else {
        unreachable!("matched above");
    };
    let index = suffix.index_of(*op, HEAD).expect("the window covers HEAD");
    assert!(!suffix.nacks(index));
    assert!(
        suffix.valid_header_at(index).is_none() || suffix.offers_body(index),
        "op {HEAD} goes out header-only above the commit point, which the merge counts \
         as a nack"
    );
}

/// Replica 1 led `OLD_VIEW` and pipelined ops 21..=26 under commit 20, the WAL
/// watermark it reboots with. Replica 2 acked all six. Replica 1 committed
/// 21..=23 and announced commit 23, then committed 24..=26 with replica 2's acks
/// and crashed before announcing them. Replica 0 never received 21..=26.
///
/// Replica 2 led `ADOPTED_VIEW` knowing commit 23. Replica 1 restarted and
/// adopted that view's `StartView` while awaiting a state transfer. Replica 2
/// then checkpointed at 23 while appending its first new prepare, so the
/// transfer replica 1 installs drops its own copies of 24..=26. Replica 2 is
/// lost before replica 0 repairs them.
#[test]
fn given_a_transfer_below_acked_ops_when_a_view_change_follows_should_not_nack_them() {
    const RESTARTED: u8 = 1;
    /// Leads `NEXT_VIEW`.
    const LAGGING: u8 = 0;
    /// The commit stamped on replica 1's pipelined prepares.
    const WATERMARK: u64 = 20;
    /// The commit replica 1 announced, and replica 2's checkpoint.
    const CHECKPOINT: u64 = 23;
    let history = history_with_watermark(WATERMARK);
    let lagging_journal = |op: u64| (op <= WATERMARK).then(|| at(&history, op));
    let announced: Vec<PrepareHeader> = (CHECKPOINT..=HEAD)
        .rev()
        .map(|op| at(&history, op))
        .collect();

    let before_restart = replica(RESTARTED);
    before_restart.init();
    before_restart.sequencer().set_sequence(HEAD);
    for op in CHECKPOINT + 1..=HEAD {
        assert!(futures::executor::block_on(send_prepare_ok(
            &before_restart,
            &at(&history, op),
            true
        )));
    }

    // Only the WAL and the install run on the runtime, each future boxed: held
    // inline, they overflow the test thread's stack in a debug build.
    let runtime = server_common::executor::create_shard_executor().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let wal_path = directory.path().join("journal.wal");
    let metadata = restarted_metadata(&runtime, &wal_path, &history, RESTARTED, WATERMARK);
    let restarted = metadata.consensus.as_ref().unwrap();
    let wal = metadata.journal.as_ref().unwrap().handle();

    let lagging = replica(LAGGING);
    lagging.init();
    lagging.sequencer().set_sequence(WATERMARK);
    lagging.restore_commit_state(WATERMARK, WATERMARK);

    let announce = start_view(
        restarted.primary_index(ADOPTED_VIEW),
        CHECKPOINT,
        &announced,
    );
    let body = &announce.as_slice()[size_of::<StartViewHeader>()..];
    restarted.handle_start_view(PlaneKind::Metadata, announce.header(), body);
    lagging.handle_start_view(PlaneKind::Metadata, announce.header(), body);
    assert_eq!(
        restarted.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );

    install_checkpoint(&runtime, &metadata, restarted, CHECKPOINT);

    reconcile(restarted, |op| {
        usize::try_from(op)
            .ok()
            .and_then(|slot| wal.header(slot).map(|header| *header))
    });
    reconcile(&lagging, lagging_journal);

    vote_on_heartbeat_timeout(restarted, NEXT_VIEW);
    vote_on_heartbeat_timeout(&lagging, NEXT_VIEW);
    refresh_metadata_dvc_suffix(restarted, metadata.journal.as_ref());
    refresh_suffix(&lagging, lagging_journal);
    let vote = restarted
        .handle_start_view_change(PlaneKind::Metadata, start_view_change(LAGGING).header())
        .into_iter()
        .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        .expect("the restarted replica votes");
    lagging.handle_start_view_change(PlaneKind::Metadata, start_view_change(RESTARTED).header());
    let message = do_view_change(RESTARTED, &vote);
    lagging.handle_do_view_change(
        PlaneKind::Metadata,
        message.header(),
        &message.as_slice()[size_of::<DoViewChangeHeader>()..],
    );

    assert_eq!(
        lagging.pending_view_body_sources(CHECKPOINT),
        [RESTARTED],
        "the restarted replica's vote is in the quorum"
    );
    let merged_head = lagging.pending_view_log().map(|log| log.op_head);
    assert!(
        merged_head.is_none_or(|op_head| op_head >= HEAD),
        "a nack quorum truncated ops {}..={HEAD}, committed in view {OLD_VIEW}: merged \
         head {merged_head:?}",
        CHECKPOINT + 1
    );
    let VsrAction::SendDoViewChange { op, suffix, .. } = &vote else {
        unreachable!("matched above");
    };
    for acked in CHECKPOINT + 1..=HEAD {
        let index = suffix
            .index_of(*op, acked)
            .expect("the window covers the op");
        assert!(
            !suffix.nacks(index)
                && (suffix.valid_header_at(index).is_none() || suffix.offers_body(index)),
            "the restarted replica nacks op {acked}, which it acked in view {OLD_VIEW}"
        );
    }
}

/// Replica 1 led `OLD_VIEW` and committed 24..=26 with the acks of replica 0,
/// which missed op 21. The checkpoint at 23 evicted that op, so replica 0 pulls
/// a state transfer. Replica 1 is lost, and replica 2 leads `ADOPTED_VIEW` with
/// a log that ends at 23. The transfer lands while replica 0 waits for the view
/// to start, and its `DoViewChange` goes out again from the changed WAL.
#[test]
fn given_a_trusted_backup_when_a_transfer_installs_during_a_view_change_should_not_nack_acked_ops()
{
    const TRUSTED: u8 = 0;
    const NEXT_PRIMARY: u8 = 2;
    const WATERMARK: u64 = 20;
    const MISSED: u64 = WATERMARK + 1;
    const CHECKPOINT: u64 = 23;
    let history = history_with_watermark(WATERMARK);
    let runtime = server_common::executor::create_shard_executor().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let backup = replica(TRUSTED);
    backup.init();
    let metadata = journaled_metadata(
        &runtime,
        &directory.path().join("journal.wal"),
        backup,
        (1..=HEAD)
            .filter(|op| *op != MISSED)
            .map(|op| at(&history, op)),
    );
    let trusted = metadata.consensus.as_ref().unwrap();
    trusted.sequencer().set_sequence(HEAD);
    trusted.restore_commit_state(WATERMARK, CHECKPOINT);
    let next_primary = replica(NEXT_PRIMARY);
    next_primary.init();
    next_primary.sequencer().set_sequence(CHECKPOINT);
    next_primary.restore_commit_state(CHECKPOINT, CHECKPOINT);
    trusted.begin_state_transfer_await();

    vote_on_heartbeat_timeout(&next_primary, ADOPTED_VIEW);
    vote_on_heartbeat_timeout(trusted, ADOPTED_VIEW);
    refresh_suffix(&next_primary, |op| {
        (op <= CHECKPOINT).then(|| at(&history, op))
    });
    refresh_metadata_dvc_suffix(trusted, metadata.journal.as_ref());
    let vote_of = |replica: u8| StartViewChangeHeader {
        view: ADOPTED_VIEW,
        ..*start_view_change(replica).header()
    };
    trusted.handle_start_view_change(PlaneKind::Metadata, &vote_of(NEXT_PRIMARY));
    next_primary.handle_start_view_change(PlaneKind::Metadata, &vote_of(TRUSTED));
    assert!(!trusted.is_normal());

    install_checkpoint(&runtime, &metadata, trusted, CHECKPOINT);

    let resent = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .find_map(|_| {
            refresh_metadata_dvc_suffix(trusted, metadata.journal.as_ref());
            advance_and_tick(trusted, PlaneKind::Metadata)
                .into_iter()
                .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        })
        .expect("the backup sends its DoViewChange again");
    let message = trusted.do_view_change_frame(&resent).unwrap();
    next_primary.handle_do_view_change(
        PlaneKind::Metadata,
        message.header(),
        &message.as_slice()[size_of::<DoViewChangeHeader>()..],
    );
    let VsrAction::SendDoViewChange { op, suffix, .. } = &resent else {
        unreachable!("matched above");
    };
    for acked in CHECKPOINT + 1..=HEAD {
        let index = suffix
            .index_of(*op, acked)
            .expect("the window covers the op");
        assert!(!suffix.nacks(index), "the backup nacks acked op {acked}");
    }
    let merged_head = next_primary.pending_view_log().map(|log| log.op_head);
    assert!(
        merged_head.is_none_or(|op_head| op_head >= HEAD),
        "the merge dropped committed ops: merged head {merged_head:?}"
    );
}

#[test]
fn given_stitched_unproven_headers_when_their_primary_is_lost_should_elect_with_two_survivors() {
    for target_view in [
        LATER_VIEW + 1,
        LATER_VIEW + 2,
        LATER_VIEW + 4,
        LATER_VIEW + 5,
    ] {
        for restart in [false, true] {
            let lagging = replica(BACKUP);
            let old_primary = replica(1);
            let next_primary = replica(2);
            let mut original = history();
            original.truncate(usize::try_from(COMMON + 1).unwrap());
            for replica in [&lagging, &old_primary, &next_primary] {
                replica.init();
                replica.sequencer().set_sequence(COMMON);
                replica.restore_commit_state(COMMON, COMMON);
                replica.set_last_prepare_checksum(at(&original, COMMON).checksum);
                replica.observe_prepare_timestamp(at(&original, COMMON).timestamp);
            }
            let lagging_journal = original.clone();
            let committed = projected_stream(&old_primary, "committed");
            old_primary.pipeline_message(PlaneKind::Metadata, &committed);
            original.push(*committed.header());
            commit_with_next_primary(&old_primary, &next_primary, &committed);
            let replacement = original.clone();
            let abandoned = projected_stream(&old_primary, "abandoned");
            old_primary.pipeline_message(PlaneKind::Metadata, &abandoned);
            original.push(*abandoned.header());
            old_primary.extend_history_certificate(HEAD, abandoned.header().checksum);

            // Replica 1 is isolated. The two remaining replicas decide view 11
            // through the votes of their heartbeat timeouts and the DVCs their
            // handlers emit.
            vote_on_heartbeat_timeout(&lagging, ADOPTED_VIEW);
            elect_from_handlers(
                &next_primary,
                &lagging,
                &replacement,
                &lagging_journal,
                ADOPTED_VIEW,
            );
            announce_from_handler(&next_primary, &lagging, &replacement, &lagging_journal);
            assert_eq!(next_primary.log_view_claim(), ADOPTED_VIEW);
            assert_eq!(lagging.log_view_claim(), ADOPTED_VIEW);
            assert!(lagging.view_log_unproven());
            let uncommitted = projected_stream(&next_primary, "replacement");
            assert_ne!(abandoned.header().checksum, uncommitted.header().checksum);

            // A restarted replica whose probes go unanswered enters the next view
            // alone, so a replica that restarts while cut off can reach a view that
            // no quorum voted for, and the merge of its stitched unproven headers
            // must still hold. Replica 0 adopted the `LATER_VIEW` `StartView` of
            // replica 2, which kept the uncommitted replacement above `COMMITTED`,
            // and later restarted in the view before `target_view`.
            let lagging = restore_backup(
                &consensus::VsrState {
                    view: target_view - 1,
                    log_view: LATER_VIEW,
                    adopted_view: Some(consensus::AdoptedView {
                        view: LATER_VIEW,
                        group: METADATA_GROUP,
                        partition_incarnation: 0,
                        op_head: HEAD,
                        commit_max: COMMITTED,
                        headers: vec![*uncommitted.header(), *committed.header()],
                    }),
                    ..lagging.vsr_state(COMMON, 0)
                },
                &lagging_journal,
            );
            assert_eq!(lagging.log_view_claim(), LATER_VIEW);
            assert_eq!(lagging.commit_min(), COMMON);
            assert_eq!(
                lagging.pending_view_log().unwrap().headers[0].checksum,
                uncommitted.header().checksum
            );

            let lagging = if restart {
                let recovered = restore_backup(&lagging.vsr_state(COMMON, 0), &lagging_journal);
                assert_eq!(recovered.adopted_view_head(), Some((LATER_VIEW, HEAD)));
                assert!(!recovered.history_certified());
                recovered
            } else {
                lagging
            };

            // Replica 2 is now permanently lost and replica 1 reconnects. Both
            // survivors retain their own bodies while the adopted identity decides the tail.
            elect_survivors(
                &lagging,
                &old_primary,
                &lagging_journal,
                &original,
                &committed,
                target_view,
            );
        }
    }
}

/// The metadata plane of replica `id` after a restart that awaits a state
/// transfer. Its WAL at `wal_path` holds `history` through `HEAD`, and
/// recovery took the commit point `watermark` from it.
fn restarted_metadata(
    runtime: &Runtime,
    wal_path: &Path,
    history: &[PrepareHeader],
    id: u8,
    watermark: u64,
) -> Metadata {
    let restarted = replica(id);
    restarted.join(JoinMode::ProbeAsBackup {
        await_state_transfer: true,
    });
    restarted.sequencer().set_sequence(HEAD);
    // Recovery takes the commit point from the WAL's embedded watermark.
    restarted.restore_commit_state(watermark, watermark);
    journaled_metadata(
        runtime,
        wal_path,
        restarted,
        (1..=HEAD).map(|op| at(history, op)),
    )
}

/// The metadata plane of `consensus`, whose WAL at `wal_path` holds `headers`.
fn journaled_metadata(
    runtime: &Runtime,
    wal_path: &Path,
    consensus: VsrConsensus,
    headers: impl Iterator<Item = PrepareHeader>,
) -> Metadata {
    let journal = runtime
        .block_on(Box::pin(PrepareJournal::open(wal_path, 0)))
        .unwrap();
    let metadata: Metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        MuxStateMachine::default(),
        None,
    );
    let wal = metadata.journal.as_ref().unwrap().handle();
    runtime.block_on(Box::pin(async {
        for header in headers {
            wal.append(
                Message::<PrepareHeader>::new(size_of::<PrepareHeader>())
                    .transmute_header(|_, slot: &mut PrepareHeader| *slot = header),
            )
            .await
            .unwrap();
        }
    }));
    metadata
}

/// Install an empty checkpoint at `op` on `metadata` through a state transfer
/// of its consensus `restarted`.
fn install_checkpoint(runtime: &Runtime, metadata: &Metadata, restarted: &VsrConsensus, op: u64) {
    let mut checkpoint = MetadataSnapshot::new(op);
    MuxStateMachine::<variadic!(Users, Streams)>::default()
        .fill_snapshot(&mut checkpoint)
        .unwrap();
    let table = ClientTable::new(CLIENTS_TABLE_MAX);
    checkpoint.client_table = Some(table.to_snapshot());
    let encoded = checkpoint.encode().unwrap();
    restarted.set_state_transfer_stage(StateTransferStage::Fetching);
    restarted.set_state_transfer_stage(StateTransferStage::Installing);
    runtime
        .block_on(Box::pin(metadata.install_state_transfer(
            &encoded,
            Vec::new(),
            table,
            op,
            op,
            0,
        )))
        .unwrap();
    restarted.set_state_transfer_stage(StateTransferStage::Idle);
}

/// `old_primary` commits [`COMMITTED`], `committed`, with the ack of
/// `next_primary`, which holds it at its head, and announces the commit.
fn commit_with_next_primary(
    old_primary: &VsrConsensus,
    next_primary: &VsrConsensus,
    committed: &Message<PrepareHeader>,
) {
    next_primary.sequencer().set_sequence(COMMITTED);
    next_primary.set_last_prepare_checksum(committed.header().checksum);
    next_primary.extend_history_certificate(COMMITTED, committed.header().checksum);
    for replica in [old_primary, next_primary] {
        assert!(replica.is_normal());
        assert!(replica.history_certified());
        assert!(!replica.view_log_unproven());
        assert!(!replica.is_transferring());
        assert_eq!(replica.sequencer().current_sequence(), COMMITTED);
        let ack: Message<PrepareOkHeader> = committed.clone().project(replica);
        assert!(matches!(
            old_primary.handle_prepare_ok(PlaneKind::Metadata, ack.header()),
            consensus::PrepareOkOutcome::Accepted { quorum_reached, .. }
                if quorum_reached == (replica.replica() == next_primary.replica())
        ));
    }
    old_primary.advance_commit_max(COMMITTED);
    assert_eq!(
        old_primary.pop_committed_prepare().unwrap().header.op,
        COMMITTED
    );
    old_primary.advance_commit_min(COMMITTED);
    next_primary.handle_commit(&iggy_binary_protocol::CommitEntry::new(
        METADATA_GROUP,
        0,
        OLD_VIEW,
        COMMITTED,
        0,
        iggy_binary_protocol::HeartbeatState::Busy,
        old_primary.replica(),
        0,
    ));
    next_primary.advance_commit_min(COMMITTED);
}

/// Replica [`BACKUP`] restarted from `record` over `journal`, which holds the
/// history through [`COMMON`]. It probes for the current view.
fn restore_backup(record: &consensus::VsrState, journal: &[PrepareHeader]) -> VsrConsensus {
    let record = consensus::VsrState::try_from(record.to_bytes().as_slice()).unwrap();
    let mut recovered = replica(BACKUP);
    recovered.set_view(record.view);
    recovered.sequencer().set_sequence(COMMON);
    recovered.restore_commit_state(COMMON, COMMON);
    recovered.set_last_prepare_checksum(at(journal, COMMON).checksum);
    let history = consensus::HistoryRecovery::new(Some(&record), false, journal.iter().copied());
    recovered.restore_history(
        history,
        (COMMON, at(journal, COMMON).checksum),
        Some(&record),
    );
    recovered.restore_adopted_view(record.adopted_view.as_ref());
    recovered.resume_adopted_view();
    recovered.init_as_backup();
    recovered.begin_view_probe();
    recovered
}

/// `lagging` and `old_primary` elect a primary of `view` without the lost
/// replica 2, each from its own journal.
fn elect_survivors(
    lagging: &VsrConsensus,
    old_primary: &VsrConsensus,
    lagging_journal: &[PrepareHeader],
    original: &[PrepareHeader],
    committed: &Message<PrepareHeader>,
    view: u32,
) {
    let (candidate, peer, candidate_journal, peer_journal) =
        if lagging.primary_index(view) == lagging.replica() {
            (lagging, old_primary, lagging_journal, original)
        } else {
            (old_primary, lagging, original, lagging_journal)
        };
    elect_from_handlers(candidate, peer, candidate_journal, peer_journal, view);
    assert_eq!(lagging.log_view_claim(), LATER_VIEW);
    assert_eq!(old_primary.log_view_claim(), OLD_VIEW);
    assert!(
        candidate.pending_view_log().is_some(),
        "view {view}: two live survivors cannot decide op {HEAD}; the missing third replica's adopted header conflicts with the other survivor's uncommitted header"
    );
    let merged = candidate.pending_view_log().unwrap();
    assert_eq!(merged.op_head, COMMITTED);
    assert_eq!(merged.headers[0].checksum, committed.header().checksum);
    if candidate.replica() == old_primary.replica() {
        announce_from_handler(candidate, peer, candidate_journal, peer_journal);
        assert!(candidate.is_normal());
        assert!(candidate.history_certified());
        assert_eq!(candidate.log_view_claim(), view);
        assert_eq!(candidate.sequencer().current_sequence(), COMMITTED);
        assert_eq!(peer.adopted_view_head(), Some((view, COMMITTED)));
        let next = projected_stream(candidate, "after-recovery");
        assert_eq!(next.header().op, HEAD);
        assert_eq!(next.header().parent, committed.header().checksum);
    }
}

fn projected_stream(consensus: &VsrConsensus, name: &str) -> Message<PrepareHeader> {
    let body = iggy_binary_protocol::requests::streams::CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(total);
    request.as_mut_slice()[header_size..total].copy_from_slice(&body);
    request
        .transmute_header(|_, header: &mut RoutedRequestHeader| {
            header.command = Command::Request;
            header.operation = Operation::CreateStream;
            header.size = u32::try_from(total).unwrap();
            header.client = 1;
            header.session = 1;
            header.request = consensus.sequencer().current_sequence() + 1;
        })
        .project(consensus)
}

fn elect_from_handlers(
    candidate: &VsrConsensus,
    peer: &VsrConsensus,
    candidate_journal: &[PrepareHeader],
    peer_journal: &[PrepareHeader],
    view: u32,
) {
    const TICK_BUDGET: usize = 100_000;
    let held = |journal: &[PrepareHeader], op: u64| {
        usize::try_from(op)
            .ok()
            .and_then(|slot| journal.get(slot).copied())
    };
    refresh_suffix(peer, |op| held(peer_journal, op));
    refresh_suffix(candidate, |op| held(candidate_journal, op));
    let (initiator, responder) = if candidate.is_primary() {
        (peer, candidate)
    } else {
        (candidate, peer)
    };
    let svc = (0..TICK_BUDGET)
        .find_map(|_| {
            advance_and_tick(initiator, PlaneKind::Metadata)
                .into_iter()
                .find_map(|action| {
                    if let VsrAction::SendStartViewChange {
                        view: announced,
                        group,
                    } = action
                        && announced == view
                    {
                        let frame = Message::<StartViewChangeHeader>::new(size_of::<
                            StartViewChangeHeader,
                        >(
                        ))
                        .transmute_header(
                            |_, header: &mut StartViewChangeHeader| {
                                header.command = Command::StartViewChange;
                                header.cluster = CLUSTER;
                                header.view = view;
                                header.replica = initiator.replica();
                                header.group = group;
                                header.size =
                                    u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
                            },
                        );
                        Some(*frame.header())
                    } else {
                        None
                    }
                })
        })
        .expect("the isolated peer's timer reaches the election view");
    let response = responder.handle_start_view_change(PlaneKind::Metadata, &svc);
    assert!(response.iter().any(|action| matches!(action, VsrAction::SendStartViewChange { view: announced, .. } if *announced == view)));
    let reply = StartViewChangeHeader {
        replica: responder.replica(),
        ..svc
    };
    let initiated = initiator.handle_start_view_change(PlaneKind::Metadata, &reply);
    let actions = if peer.replica() == responder.replica() {
        response
    } else {
        initiated
    };
    let vote = actions
        .into_iter()
        .find(|action| matches!(action, VsrAction::SendDoViewChange { .. }))
        .expect("the peer responds with its real DVC");
    let frame = do_view_change(peer.replica(), &vote);
    candidate.handle_do_view_change(
        PlaneKind::Metadata,
        frame.header(),
        &frame.as_slice()[size_of::<DoViewChangeHeader>()..],
    );
}

fn announce_from_handler(
    primary: &VsrConsensus,
    backup: &VsrConsensus,
    primary_journal: &[PrepareHeader],
    backup_journal: &[PrepareHeader],
) {
    let held = |journal: &[PrepareHeader], op: u64| {
        usize::try_from(op)
            .ok()
            .and_then(|slot| journal.get(slot).copied())
    };
    reconcile(primary, |op| held(primary_journal, op));
    assert!(
        !primary.view_log_unproven(),
        "only the proven survivor can announce"
    );
    let announced_head = primary.pending_view_log().unwrap().op_head;
    // The plane resets this marker when its proved merge truncates the tail.
    primary.set_last_prepare_checksum(held(primary_journal, announced_head).unwrap().checksum);
    let action = primary
        .start_pending_view(PlaneKind::Metadata)
        .into_iter()
        .find(|action| matches!(action, VsrAction::SendStartView { .. }))
        .expect("the proven primary starts the merged view");
    let VsrAction::SendStartView {
        view,
        op,
        commit,
        suffix,
        ..
    } = action
    else {
        unreachable!()
    };
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + size_of_val(suffix.as_slice());
    let mut frame = Message::<StartViewHeader>::new(total);
    encode_prepare_headers(&suffix, &mut frame.as_mut_slice()[header_size..total]);
    let frame = frame.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = CLUSTER;
        header.view = view;
        header.op = op;
        header.commit = commit;
        header.replica = primary.replica();
        header.group = METADATA_GROUP;
        header.size = u32::try_from(total).unwrap();
    });
    backup
        .handle_start_view_guarded(
            PlaneKind::Metadata,
            frame.header(),
            &frame.as_slice()[header_size..],
            |op| held(backup_journal, op),
        )
        .expect("the emitted StartView does not contradict applied history");
    reconcile(backup, |op| held(backup_journal, op));
}

/// A replica restored at `OLD_VIEW`, as every boot path starts one.
fn replica(id: u8) -> VsrConsensus {
    let mut consensus = VsrConsensus::new(
        CLUSTER,
        id,
        REPLICA_COUNT,
        METADATA_GROUP,
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    consensus.restore_history(
        consensus::HistoryRecovery::Certified {
            view: OLD_VIEW,
            truncate_from: None,
        },
        (0, 0),
        None,
    );
    consensus
}

/// The suffix snapshot `refresh_metadata_dvc_suffix` takes before a view change
/// handler, over a journal answering `held`.
fn refresh_suffix(consensus: &VsrConsensus, held: impl Fn(u64) -> Option<PrepareHeader>) {
    let op = consensus.sequencer().current_sequence();
    let adopted = adopted_view_headers(consensus);
    consensus.set_local_dvc_suffix(build_dvc_suffix(
        consensus.commit_max().min(op),
        op,
        held,
        adopted.as_ref().map(|log| log.headers.as_slice()),
        consensus.view_log_unproven_range(),
    ));
}

/// Tick `consensus` until its heartbeat timeout fires. The replica no longer
/// hears its primary, so it votes for `view`, and the `StartViewChange` of a
/// survivor that votes the same completes a quorum of votes.
fn vote_on_heartbeat_timeout(consensus: &VsrConsensus, view: u32) {
    let voted = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .flat_map(|_| advance_and_tick(consensus, PlaneKind::Metadata))
        .any(|action| {
            matches!(action, VsrAction::SendStartViewChange { view: next, .. } if next == view)
        });
    assert!(
        voted,
        "replica {} votes for view {view}",
        consensus.replica()
    );
}

/// The proof `reconcile_metadata_view_divergence` takes of an adopted view
/// once the replica is not transferring, over a journal answering `held`.
fn reconcile(consensus: &VsrConsensus, held: impl Fn(u64) -> Option<PrepareHeader>) {
    let pending = consensus
        .pending_view_log()
        .expect("the StartView carried headers");
    match view_log_proof(
        consensus.commit_min(),
        &pending.headers,
        pending.op_head,
        held,
    ) {
        ViewLogProof::Proven => consensus.settle_view_log_proof(),
        ViewLogProof::Missing {
            op,
            unproven_through,
        } => consensus.fence_view_log(op, unproven_through),
        ViewLogProof::Divergent { first, last } => {
            panic!("ops {first}..={last} diverge from the adopted view");
        }
    }
}

/// The `ADOPTED_VIEW` `StartView` carrying `headers`, high-to-low.
fn start_view(primary: u8, commit: u64, headers: &[PrepareHeader]) -> Message<StartViewHeader> {
    let header_size = size_of::<StartViewHeader>();
    let total = header_size + size_of_val(headers);
    let mut message = Message::<StartViewHeader>::new(total);
    encode_prepare_headers(headers, &mut message.as_mut_slice()[header_size..total]);
    message.transmute_header(|_, header: &mut StartViewHeader| {
        header.command = Command::StartView;
        header.cluster = CLUSTER;
        header.view = ADOPTED_VIEW;
        header.op = HEAD;
        header.commit = commit;
        header.replica = primary;
        header.group = METADATA_GROUP;
        header.size = u32::try_from(total).unwrap();
    })
}

fn start_view_change(replica: u8) -> Message<StartViewChangeHeader> {
    Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>()).transmute_header(
        |_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = CLUSTER;
            header.view = NEXT_VIEW;
            header.replica = replica;
            header.group = METADATA_GROUP;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
        },
    )
}

/// The frame the shard sends for `vote`, as `dispatch_vsr_actions` builds it.
fn do_view_change(replica: u8, vote: &VsrAction) -> Message<DoViewChangeHeader> {
    let VsrAction::SendDoViewChange {
        view,
        log_view,
        op,
        commit,
        group,
        suffix,
        ..
    } = vote
    else {
        panic!("not a DoViewChange: {vote:?}");
    };
    let header_size = size_of::<DoViewChangeHeader>();
    let total = header_size + suffix.encoded_len();
    let mut message = Message::<DoViewChangeHeader>::new(total);
    suffix.encode_into(&mut message.as_mut_slice()[header_size..total]);
    message.transmute_header(|_, header: &mut DoViewChangeHeader| {
        header.command = Command::DoViewChange;
        header.cluster = CLUSTER;
        header.replica = replica;
        header.view = *view;
        header.log_view = *log_view;
        header.op = *op;
        header.commit = *commit;
        header.group = *group;
        header.nack_bitset = suffix.nack_bitset();
        header.present_bitset = suffix.present_bitset();
        header.size = u32::try_from(total).unwrap();
    })
}
