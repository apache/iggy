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

use super::groups::{change_view, commit_partition_submit};
use super::{
    CLUSTER_ID, FailureCause, FailureRecord, ReconcilerCtx, StorageDates, TestLanes, TestMux,
    assignment, build_test_shard_with_inbox, reconcile_pass, registry, seed_delete_topic,
    seed_topic, test_config,
};
use crate::partition_reconciler::MountedRole::{Learner, Voter, VoterWithoutPrimary};
use crate::partition_reconciler::{
    MountedCopy, STRANDED_COPY_GRACE, SourceCopyDuty, copy_duty, incoming_copy, left_behind_copy,
    owes_source_copy,
};
use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle, Sequencer, Status};
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{Command, Operation, RoutedRequestHeader};
use iggy_common::{Durability, StorageIncarnation};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration, node_mask};
use server_common::Message;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use shard::shards_table::ShardsTable;
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::time::Instant;
use tempfile::TempDir;

const SOURCE_ONLY: u8 = 2;
const INCOMING: u8 = 3;
/// Partition 0 of topic 0 of stream 0.
const MOVED: IggyNamespace = IggyNamespace::from_raw(0);
/// The disk that the static roster binds to node [`SOURCE_ONLY`].
const DONOR_DISK: u128 = 0x10 + SOURCE_ONLY as u128;
/// Enough passes for a teardown, its confirmation and one more check.
const RELEASE_PASSES: usize = 4;

#[test]
fn given_a_source_only_copy_when_target_witnesses_are_missing_should_hold_it() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1]);

    assert_eq!(copy_duty(record, SOURCE_ONLY), SourceCopyDuty::Hold);
}

#[test]
fn given_one_waived_target_when_releasing_the_last_source_donor_should_hold_it_until_a_real_ack() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1]);
    record.waived_nodes = node_mask(&[INCOMING]);
    assert_eq!(copy_duty(record.clone(), SOURCE_ONLY), SourceCopyDuty::Hold);
    record.acked_nodes |= node_mask(&[INCOMING]);
    record.waived_nodes = 0;
    assert_eq!(
        copy_duty(record.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(record))
    );
}

#[test]
fn given_every_target_node_witnessed_when_judging_a_source_only_copy_should_release_it() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1, INCOMING]);

    assert_eq!(
        copy_duty(record.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(record))
    );
}

#[test]
fn given_a_recorded_release_when_judging_the_copy_again_should_owe_nothing() {
    let mut record = moved([0, 1, 2], [0, 1, 3], confirmed());
    record.acked_nodes = node_mask(&[0, 1, INCOMING]);
    record.released_nodes = node_mask(&[SOURCE_ONLY]);

    assert_eq!(copy_duty(record, SOURCE_ONLY), SourceCopyDuty::None);
}

#[test]
fn given_a_move_before_its_confirmation_or_a_kept_node_when_judging_should_owe_nothing() {
    let staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);
    assert_eq!(copy_duty(staging, SOURCE_ONLY), SourceCopyDuty::None);

    let mut kept = moved([0, 1, 2], [0, 1, 3], confirmed());
    kept.acked_nodes = node_mask(&[0, 1, INCOMING]);
    assert_eq!(copy_duty(kept, 0), SourceCopyDuty::None);
}

#[test]
fn given_a_replacement_move_with_retained_donors_when_staging_and_confirming_should_hold_until_targets_settle()
 {
    let mut staging = moved([0, 1, 3], [0, 1, 4], MovePhase::Staging);
    staging
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));
    assert_eq!(
        copy_duty(staging.clone(), SOURCE_ONLY),
        SourceCopyDuty::Hold
    );

    let mut confirmed_partial = moved([0, 1, 3], [0, 1, 4], confirmed());
    confirmed_partial
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));
    confirmed_partial.acked_nodes = node_mask(&[0, 1]);
    assert_eq!(
        copy_duty(confirmed_partial.clone(), SOURCE_ONLY),
        SourceCopyDuty::Hold
    );

    confirmed_partial.acked_nodes = node_mask(&[0, 1, 4]);
    assert_eq!(
        copy_duty(confirmed_partial.clone(), SOURCE_ONLY),
        SourceCopyDuty::Release(Box::new(confirmed_partial))
    );
}

#[test]
fn given_a_move_when_choosing_incoming_copies_should_mount_target_nodes_until_confirmation() {
    let staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);
    assert!(incoming_copy(&staging, INCOMING));
    assert!(incoming_copy(&staging, 0));
    assert!(!incoming_copy(&staging, SOURCE_ONLY));

    assert!(incoming_copy(&moved([0, 1, 2], [0, 1, 3], cut()), INCOMING));
    assert!(!incoming_copy(
        &moved([0, 1, 2], [0, 1, 3], confirmed()),
        INCOMING
    ));
}

#[test]
fn given_a_copy_when_its_move_passed_it_by_should_name_it_left_behind() {
    let staging = MovePhase::Staging;
    // (phase, node, role, epoch, committed voter epoch, left behind)
    let cases = [
        (staging, INCOMING, Learner, 0, None, false),
        (cut(), INCOMING, Learner, 0, None, true),
        (cut(), INCOMING, Learner, 1, None, true),
        (confirmed(), 0, Voter, 0, Some(1), true),
        (confirmed(), 0, Voter, 1, Some(1), false),
        (confirmed(), SOURCE_ONLY, Voter, 0, None, false),
        (cut(), 0, Voter, 0, Some(0), false),
        (cut(), 0, VoterWithoutPrimary, 0, Some(0), true),
        (cut(), 0, VoterWithoutPrimary, 1, Some(0), false),
        (cut(), SOURCE_ONLY, VoterWithoutPrimary, 0, Some(0), false),
        (staging, 0, VoterWithoutPrimary, 0, Some(0), false),
        (confirmed(), 0, VoterWithoutPrimary, 0, Some(1), true),
        (confirmed(), 0, VoterWithoutPrimary, 1, Some(1), false),
    ];
    for (phase, node, role, epoch, committed, expected) in cases {
        let record = moved([0, 1, 2], [0, 1, 3], phase);
        let copy = MountedCopy { node, epoch, role };
        assert_eq!(
            left_behind_copy(Some(&record), copy, committed),
            expected,
            "{phase:?} {copy:?} committed {committed:?}"
        );
    }
}

#[test]
fn given_a_cut_when_every_voter_leaves_should_keep_learners_until_confirmation() {
    let learner = MountedCopy {
        node: INCOMING,
        epoch: 0,
        role: Learner,
    };
    assert!(
        !left_behind_copy(Some(&moved([0, 1, 2], [3, 4, 5], cut())), learner, None),
        "the sealed source is the only copy of the history the target can reach"
    );
    let mut partial = moved([0, 1, 2], [2, 3, 4], cut());
    assert!(
        left_behind_copy(Some(&partial), learner, None),
        "a target copy holds a recorded cut, and the source may miss the vote of node 2"
    );
    partial
        .retained_donors
        .insert(5, StorageIncarnation::from(105));
    assert!(
        left_behind_copy(Some(&partial), learner, None),
        "an earlier donor is no voter of this source"
    );
    assert!(
        left_behind_copy(
            Some(&moved([0, 1, 2], [3, 4, 5], confirmed())),
            learner,
            None
        ),
        "a confirming target quorum holds the history to rebuild from"
    );
}

#[test]
fn given_a_voter_below_the_committed_epoch_when_no_move_covers_it_should_name_it_left_behind() {
    let later = moved([1, 0, 2], [1, 0, 3], MovePhase::Staging);
    let mut source = later.source.clone();
    source.epoch = 1;
    let later = MoveRecord { source, ..later };
    let at_epoch = |epoch| MountedCopy {
        node: 0,
        epoch,
        role: Voter,
    };

    assert!(
        left_behind_copy(None, at_epoch(0), Some(1)),
        "a member cut off across a completed reorder"
    );
    assert!(
        left_behind_copy(Some(&later), at_epoch(0), Some(1)),
        "a member still below the source of the next move"
    );
    assert!(!left_behind_copy(None, at_epoch(1), Some(1)));
    let learner = MountedCopy {
        role: Learner,
        ..at_epoch(0)
    };
    assert!(left_behind_copy(None, learner, None));
}

/// A restart puts the copy into the target, and so must a node that stays up.
/// Its history is one of the few that the target has, so no file may go.
#[compio::test]
async fn given_a_voter_without_a_primary_when_it_missed_the_recorded_cut_should_load_its_files_into_the_target()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, _lanes) = voter_that_missed_the_cut(&tmp).await;
    let partitions = ctx.shard.plane.partitions();
    reconcile_pass(&ctx).await;
    assert_eq!(
        voter(&ctx).map(|copy| (copy.epoch, copy.last_op, copy.topic_messages)),
        Some((0, 1, 1)),
        "the source may still bring the cut within the grace"
    );

    end_grace(&ctx);
    reconcile_pass(&ctx).await;
    assert!(
        !partitions.contains(&MOVED) && !partitions.is_tombstoned(&MOVED),
        "the copy is unmounted, and no fence blocks its next mount"
    );
    reconcile_pass(&ctx).await;

    let reloaded = voter(&ctx).expect("the copy comes back");
    assert_eq!(
        (reloaded.epoch, reloaded.last_op, reloaded.trusted),
        (1, 1, false),
        "the copy keeps its history and votes in the target once it is proven"
    );
    let other = TempDir::new().unwrap();
    drop(voter_that_missed_the_cut(&other).await);
    let (restarted, _restarted_lanes) = moving_node(&other, 0);
    record_cut(&restarted);
    reconcile_pass(&restarted).await;
    assert_eq!(
        Some(reloaded),
        voter(&restarted),
        "a reload leaves the copy that a restart leaves"
    );
}

/// Three copies elect no primary while two of them are empty, so a stranded
/// learner may not lose what it pulled either.
#[compio::test]
async fn given_a_learner_when_it_missed_the_recorded_cut_should_load_its_files_into_the_target() {
    let tmp = TempDir::new().unwrap();
    let (ctx, _lanes) = moving_node(&tmp, INCOMING);
    let partitions = ctx.shard.plane.partitions();
    reconcile_pass(&ctx).await;
    assert_eq!(
        partitions.with_partition(&MOVED, |partition| partition.consensus().is_learner()),
        Some(true)
    );
    let directory =
        ctx.config
            .get_partition_path(MOVED.stream_id(), MOVED.topic_id(), MOVED.partition_id());
    let pulled = Path::new(&directory).join("pulled");
    std::fs::write(&pulled, []).unwrap();
    record_cut(&ctx);
    reconcile_pass(&ctx).await;
    end_grace(&ctx);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert!(!partitions.is_tombstoned(&MOVED), "the load refused it");
    assert_eq!(voter(&ctx).map(|copy| copy.epoch), Some(1));
    assert!(pulled.exists(), "the learner lost its files");
}

/// The tombstone of a failed unmount names no reason. A retry that deletes
/// would destroy the history that the unmount had to keep.
#[compio::test]
async fn given_a_failed_unmount_of_a_left_behind_copy_when_retried_should_keep_its_files() {
    let tmp = TempDir::new().unwrap();
    let (ctx, _lanes) = voter_that_missed_the_cut(&tmp).await;
    fail_unmount(&ctx);

    reconcile_pass(&ctx).await;
    assert!(
        !ctx.shard.plane.partitions().contains(&MOVED),
        "the retry unmounts the copy"
    );
    reconcile_pass(&ctx).await;

    assert_eq!(
        voter(&ctx).map(|copy| (copy.epoch, copy.last_op)),
        Some((1, 1))
    );
    assert!(ctx.failure_state.borrow().is_empty());
}

#[compio::test]
async fn given_a_failed_unmount_when_its_partition_is_recreated_should_serve_nothing_of_the_old_one()
 {
    const RECREATE_OP: u64 = 100;
    let tmp = TempDir::new().unwrap();
    let (ctx, _lanes) = voter_that_missed_the_cut(&tmp).await;
    let deleted = open_move(&ctx).partition_incarnation;
    fail_unmount(&ctx);
    let mux = &ctx.shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, RECREATE_OP, 0, 0);
    seed_topic(mux, RECREATE_OP + 1, 0, "recreated", vec![assignment(0, 1)]);

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!(
        voter(&ctx).map(|copy| (copy.epoch, copy.last_op, copy.topic_messages)),
        Some((0, 0, 0))
    );
    let recreated = mux.streams().created_revision_for_namespace(MOVED);
    assert_ne!(recreated, Some(deleted));
    assert_eq!(ctx.shard.shards_table().epoch_for(MOVED), recreated);
    assert!(ctx.failure_state.borrow().is_empty());
}

/// After a restart neither the committed assignment nor a partition change
/// names the copy a confirmed move left on its donor, and nothing is mounted.
#[compio::test]
async fn given_a_restarted_donor_holding_its_released_files_when_reconciled_should_delete_them_before_reporting()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, lanes, namespace) = releasing_donor(&tmp, 1, 0);
    let directory = ctx.config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let directory = Path::new(&directory);
    std::fs::create_dir_all(directory).unwrap();
    std::fs::write(directory.join("00000000000000000000.log"), b"held").unwrap();

    let mut reports = Vec::new();
    for _ in 0..RELEASE_PASSES {
        reconcile_pass(&ctx).await;
        let reported = release_reports(&lanes);
        assert!(
            reported.is_empty() || !directory.exists(),
            "the release was reported while the files remain"
        );
        reports.extend(reported);
    }

    assert!(!directory.exists(), "the released files remain");
    let record = ctx
        .shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partition_move(namespace)
        .expect("the release is not committed here");
    assert_eq!(
        reports,
        [record.release_report(SOURCE_ONLY, DONOR_DISK)],
        "the donor reports its release once"
    );
}

/// The shards of a node share one partition root, so a peer shard that finds
/// the files gone may run while the owning shard still has the copy mounted.
#[compio::test]
async fn given_a_released_copy_of_another_shard_when_a_peer_reconciles_should_clear_its_route_without_reporting()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, lanes, namespace) = releasing_donor(&tmp, 2, 1);
    let epoch = ctx
        .shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .expect("the moved partition is committed");
    ctx.shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(1), epoch));

    for _ in 0..RELEASE_PASSES {
        reconcile_pass(&ctx).await;
    }

    assert_eq!(
        ctx.shard.shards_table().epoch_for(namespace),
        None,
        "the peer kept its route to the released copy"
    );
    assert_eq!(
        release_reports(&lanes),
        [],
        "a shard that does not own the copy reported its release"
    );
}

/// Node 0 stored one message, never got the recorded cut and changes its view.
async fn voter_that_missed_the_cut(tmp: &TempDir) -> (Rc<ReconcilerCtx>, TestLanes) {
    let (ctx, lanes) = moving_node(tmp, 0);
    reconcile_pass(&ctx).await;
    commit_partition_submit(&ctx.shard, MOVED, write_request(&ctx)).await;
    record_cut(&ctx);
    change_view(&ctx.shard, MOVED);
    (ctx, lanes)
}

/// A node whose metadata holds the move of [`MOVED`] from node [`SOURCE_ONLY`]
/// to node [`INCOMING`]. It runs on the disk that the move binds to it.
fn moving_node(tmp: &TempDir, node: u8) -> (Rc<ReconcilerCtx>, TestLanes) {
    const NODES: u8 = 4;
    const STATIC_ROSTER: u32 = 0b1111;
    const MOVE_OP: u64 = 10;
    const LANE_CAPACITY: usize = 16;
    let config = test_config(tmp);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, TestMux::default(), LANE_CAPACITY);
    let streams = shard.plane.metadata().mux_stm.streams();
    let members = [0, 1, SOURCE_ONLY];
    streams.seed_namespace_on(MOVED, MOVED.inner(), 0, Durability::Persisted, &members);
    streams.seed_partition_move(MOVED, STATIC_ROSTER, &[0, 1, INCOMING], MOVE_OP);
    let ctx = ReconcilerCtx::new(shard, Rc::new(config), CLUSTER_ID, node, NODES);
    let mut disk = StorageDates::default();
    disk.incarnation = Some(StorageIncarnation::from(0x10 + u128::from(node)));
    ctx.storage_dates.set(Some(disk));
    (Rc::new(ctx), lanes)
}

/// Shard 0 of donor node [`SOURCE_ONLY`] on a node of `shards` shards, once
/// every target confirmed the move of the returned partition, which shard
/// `owner` owns. The donor owes the release of its copy. Shard 0's lane, where
/// release reports go, is kept.
fn releasing_donor(
    tmp: &TempDir,
    shards: u16,
    owner: u16,
) -> (Rc<ReconcilerCtx>, TestLanes, IggyNamespace) {
    const NODES: u8 = 4;
    const STATIC_ROSTER: u32 = 0b1111;
    const MOVE_OP: u64 = 10;
    const LANE_CAPACITY: usize = 64;
    const TOPICS_TRIED: usize = 64;
    let config = test_config(tmp);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, TestMux::default(), LANE_CAPACITY);
    let mut shard = Rc::into_inner(shard).expect("freshly built shard is uniquely owned");
    let mut senders = vec![lanes.main_tx.clone()];
    for peer in 1..shards {
        let (sender, ..) = shard::shard_channel(peer, LANE_CAPACITY, LANE_CAPACITY);
        senders.push(sender);
    }
    shard.attach_senders(senders);
    let namespace = (0..TOPICS_TRIED)
        .map(|topic| IggyNamespace::new(0, topic, 0))
        .find(|namespace| shard.partition_shards().shard_for(namespace) == owner)
        .expect("some topic hashes to every shard");

    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        0,
        Durability::Persisted,
        &[0, 1, SOURCE_ONLY],
    );
    streams.seed_partition_move(namespace, STATIC_ROSTER, &[0, 1, INCOMING], MOVE_OP);
    let record = streams.partition_move(namespace).expect("the seeded move");
    streams.seed_cluster_report(
        ReportClusterTransitionRequest::CutCommitted {
            operation_id: record.operation_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source_epoch: record.source.epoch,
            cut_op: 2,
            cut_checksum: 5,
            cut_view: 0,
        },
        record.operation_id + 1,
    );
    streams.seed_cluster_report(
        ReportClusterTransitionRequest::Confirmed {
            operation_id: record.operation_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            target_epoch: record.target.epoch,
            confirm_op: 3,
            acked_nodes: node_mask(&record.target.members),
        },
        record.operation_id + 2,
    );
    let confirmed = streams
        .partition_move(namespace)
        .expect("the confirmed move");
    assert!(
        matches!(
            copy_duty(confirmed, SOURCE_ONLY),
            SourceCopyDuty::Release(_)
        ),
        "the donor owes the release of its copy"
    );

    let ctx = ReconcilerCtx::new(
        Rc::new(shard),
        Rc::new(config),
        CLUSTER_ID,
        SOURCE_ONLY,
        NODES,
    );
    let mut disk = StorageDates::default();
    disk.incarnation = Some(StorageIncarnation::from(DONOR_DISK));
    ctx.storage_dates.set(Some(disk));
    (Rc::new(ctx), lanes, namespace)
}

/// The source releases a test shard sent to shard 0.
fn release_reports(lanes: &TestLanes) -> Vec<ReportClusterTransitionRequest> {
    let mut reports = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
            shard::MetadataSubmit::ReportClusterTransition(
                report @ (ReportClusterTransitionRequest::Released { .. }
                | ReportClusterTransitionRequest::BoundSourceReleased { .. }),
            ),
        )) = frame
        {
            reports.push(report);
        }
    }
    reports
}

fn open_move(ctx: &ReconcilerCtx) -> MoveRecord {
    let streams = ctx.shard.plane.metadata().mux_stm.streams();
    streams.partition_move(MOVED).expect("the seeded move")
}

fn record_cut(ctx: &ReconcilerCtx) {
    let record = open_move(ctx);
    ctx.shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .seed_cluster_report(
            ReportClusterTransitionRequest::CutCommitted {
                operation_id: record.operation_id,
                namespace: record.namespace,
                partition_incarnation: record.partition_incarnation,
                source_epoch: record.source.epoch,
                cut_op: 2,
                cut_checksum: 5,
                cut_view: 0,
            },
            record.operation_id + 1,
        );
    assert!(matches!(
        open_move(ctx).phase,
        MovePhase::CutCommitted { .. }
    ));
}

/// What a teardown leaves whose writers did not settle in time.
fn fail_unmount(ctx: &ReconcilerCtx) {
    ctx.shard.plane.partitions().tombstone(MOVED);
    ctx.shard.shards_table().remove(&MOVED);
    ctx.failure_state.borrow_mut().insert(
        (MOVED, FailureCause::Unmount),
        FailureRecord {
            attempts: 1,
            next_retry_at: Instant::now(),
        },
    );
}

fn write_request(ctx: &ReconcilerCtx) -> Message<RoutedRequestHeader> {
    let payload = Bytes::from_static(b"kept");
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            id: 1,
            payload_length: u32::try_from(payload.len()).unwrap(),
            ..Default::default()
        },
        payload,
        user_headers: None,
    });
    SendMessagesOwned::from_messages(MOVED, &messages)
        .unwrap()
        .encode_request(RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::SendMessages,
            client: 1,
            session: 1,
            request: 1,
            group: MOVED.inner(),
            partition_incarnation: open_move(ctx).partition_incarnation,
            ..Default::default()
        })
        .unwrap()
}

/// A mounted voter copy of [`MOVED`], and what its topic counts on this node.
#[derive(Debug, PartialEq, Eq)]
struct VoterCopy {
    epoch: u64,
    last_op: u64,
    view: u32,
    status: Status,
    trusted: bool,
    topic_messages: u64,
}

fn voter(ctx: &ReconcilerCtx) -> Option<VoterCopy> {
    let stats =
        registry(ctx).partition_get(MOVED.stream_id(), MOVED.topic_id(), MOVED.partition_id());
    ctx.shard
        .plane
        .partitions()
        .with_partition(&MOVED, |partition| {
            let consensus = partition.consensus();
            assert!(!consensus.is_learner());
            VoterCopy {
                epoch: consensus.configuration_epoch(),
                last_op: consensus.sequencer().current_sequence(),
                view: consensus.view(),
                status: consensus.status(),
                trusted: !consensus.awaits_recovery_view(),
                topic_messages: stats
                    .expect("a mounted partition is counted")
                    .parent()
                    .messages_count_inconsistent(),
            }
        })
}

fn end_grace(ctx: &ReconcilerCtx) {
    let mut stranded = ctx.stranded_copies.borrow_mut();
    let since = stranded.get_mut(&MOVED).expect("the copy is left behind");
    *since = since
        .checked_sub(STRANDED_COPY_GRACE)
        .expect("the monotonic clock is past the grace");
}

const fn cut() -> MovePhase {
    MovePhase::CutCommitted {
        cut_op: 9,
        cut_checksum: 5,
        cut_view: 1,
        target_view: 3,
    }
}

#[test]
fn given_any_move_when_asking_whether_a_node_owes_a_copy_should_match_the_duty() {
    let mut release = moved([0, 1, 2], [0, 1, 3], confirmed());
    release.acked_nodes = node_mask(&[0, 1, INCOMING]);

    let mut hold = moved([0, 1, 2], [0, 1, 3], confirmed());
    hold.acked_nodes = node_mask(&[0, 1]);

    let mut released = moved([0, 1, 2], [0, 1, 3], confirmed());
    released.acked_nodes = node_mask(&[0, 1, INCOMING]);
    released.released_nodes = node_mask(&[SOURCE_ONLY]);

    let mut retained_staging = moved([0, 1, 3], [0, 1, 4], MovePhase::Staging);
    retained_staging
        .retained_donors
        .insert(SOURCE_ONLY, StorageIncarnation::from(102));

    let plain_staging = moved([0, 1, 2], [0, 1, 3], MovePhase::Staging);

    for record in [release, hold, released, retained_staging, plain_staging] {
        for node in [0, 1, SOURCE_ONLY, INCOMING] {
            assert_eq!(
                owes_source_copy(&record, node),
                copy_duty(record.clone(), node) != SourceCopyDuty::None,
                "{:?} node {node}",
                record.phase
            );
        }
    }
}

fn confirmed() -> MovePhase {
    MovePhase::Confirmed {
        cut_op: 9,
        cut_checksum: 5,
        target_view: 3,
        confirm_op: 10,
    }
}

fn moved(source: [u8; 3], target: [u8; 3], phase: MovePhase) -> MoveRecord {
    MoveRecord {
        operation_id: 41,
        request_id: 7,
        namespace: 9,
        partition_incarnation: 3,
        source: StoredConfiguration {
            epoch: 0,
            members: source.to_vec(),
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: target.to_vec(),
            incarnations: target
                .iter()
                .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                .collect(),
        },
        primary_node: target[0],
        phase,
        acked_nodes: 0,
        released_nodes: 0,
        store_checks: BTreeMap::new(),
        waived_nodes: 0,
        abandonment: None,
        retained_donors: BTreeMap::new(),
        superseded_by: None,
        created_at_us: 0,
        updated_op: 0,
        staged_nodes: 0,
    }
}
