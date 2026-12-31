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

//! What a node answers its link peers for the positions of a `geo_link` log
//! until a round read each of its replicas of the log.

use std::collections::BTreeSet;

use super::segment_uploads::namespace;
use super::*;
use crate::geo_link_positions::{LinkLog, LinkPositions, LinkPositionsNotReady};
use crate::geo_positions::{
    FoldedPrimary, GeoPositionSettings, GeoPositionsReport, GeoReportRequest,
};
use consensus::{JoinMode, ReplicaSet, Sequencer};
use iggy_binary_protocol::responses::consumer_offsets::GeoPositionsResponse;
use iggy_common::GeoMode;
use iggy_object_store::GeoLog;
use metadata::stm::consumer_group::ConsumerGroup;
use metadata::stm::shadow::ShadowTopic;

const ORIGIN: &str = "dc-a";
const ORIGIN_CLUSTER_UID: u128 = 7;
const PEER_STREAM_ID: u64 = 7;
const PEER_CREATED_REVISION: u64 = 41;
/// The revision of the partitions here, which an in-memory partition starts
/// at.
const LOCAL_CREATED_REVISION: u64 = 0;
/// The node's publish interval, which each round here waits out, because
/// the monotonic clock paces the rounds.
const PUBLISH_INTERVAL: Duration = Duration::from_millis(1);
const GROUP_ID: u64 = 3;

/// The log of the linked shadow topic of [`linked_shadow_metadata`].
fn link() -> LinkLog {
    LinkLog {
        log: GeoLog {
            origin: ORIGIN.to_owned(),
            stream_id: PEER_STREAM_ID,
            topic_id: 0,
            created_revision: PEER_CREATED_REVISION,
        },
        origin_cluster_uid: ORIGIN_CLUSTER_UID,
    }
}

/// A shard whose replica of the partition [`namespace`] of a linked shadow
/// topic is the primary of a running view, and whose rounds write `board`.
fn linked_owner(board: &LinkPositions) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.plane.inner_mut().0 = linked_shadow_metadata();
    for partition_id in 0..TEST_PARTITIONS {
        owner.shards_table.insert(
            IggyNamespace::new(0, 0, partition_id),
            PartitionLocation::new(ShardId::new(0), LOCAL_CREATED_REVISION),
        );
    }
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .register_builtin_state_machines()
        .unwrap();
    owner.set_geo_positions(Some(GeoPositionSettings {
        origin: "dc-b".to_owned(),
        peers: Vec::new(),
        publish_interval: PUBLISH_INTERVAL,
        offset_upload_interval: None,
        resume_timeout: Duration::from_secs(3600),
        link_peers: vec![ORIGIN.to_owned()],
        link_positions: board.clone(),
    }));
    owner
}

/// A [`linked_owner`] that just started, whose replica probes for its view.
fn restarted_owner(board: &LinkPositions) -> IoTestShard {
    let owner = linked_owner(board);
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .join(JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        });
    owner
}

/// A linked shadow topic of [`ORIGIN`] without groups, so a round has
/// nothing to fold.
fn linked_shadow_metadata() -> IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    (),
    IoTestMetadata,
    HeldSuperblock,
> {
    let mut stream = Stream::default();
    stream.shadow = Some(ShadowStream {
        origin: ORIGIN.to_owned(),
        cluster_uid: ORIGIN_CLUSTER_UID,
        stream_id: PEER_STREAM_ID,
    });
    let mut topic = Topic {
        shadow: Some(ShadowTopic {
            created_revision: PEER_CREATED_REVISION,
            deleted_at: None,
            retention: ShadowRetention::default(),
            geo_mode: GeoMode::GeoLink,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        }),
        ..Default::default()
    };
    for partition_id in 0..TEST_PARTITIONS {
        topic.partitions.push(Partition::new(
            partition_id,
            IggyNamespace::new(0, 0, partition_id).inner(),
            IggyTimestamp::default(),
            LOCAL_CREATED_REVISION,
            0,
        ));
    }
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    metadata_of(inner)
}

fn metadata_of(
    inner: StreamsInner,
) -> IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    (),
    IoTestMetadata,
    HeldSuperblock,
> {
    let metadata = IoTestMetadata::new((Users::default(), (inner.into(), ())));
    IggyMetadata::new(None, None, None, None, metadata, None)
}

fn single_partition_metadata(
    members: Option<ReplicaSet>,
) -> IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    (),
    IoTestMetadata,
    HeldSuperblock,
> {
    let mut stream = Stream::default();
    stream.shadow = Some(ShadowStream {
        origin: ORIGIN.to_owned(),
        cluster_uid: ORIGIN_CLUSTER_UID,
        stream_id: PEER_STREAM_ID,
    });
    let mut topic = Topic {
        shadow: Some(ShadowTopic {
            created_revision: PEER_CREATED_REVISION,
            deleted_at: None,
            retention: ShadowRetention::default(),
            geo_mode: GeoMode::GeoLink,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        }),
        ..Default::default()
    };
    let mut partition_meta = Partition::new(
        0,
        namespace().inner(),
        IggyTimestamp::default(),
        LOCAL_CREATED_REVISION,
        0,
    );
    partition_meta.members = members;
    topic.partitions.push(partition_meta);
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    metadata_of(inner)
}

/// Build a shard of `topology = (self_replica_id, replica_count)` with a
/// linked shadow topic whose partition optionally sets explicit `members`,
/// mounting a replica of [`namespace`] when `mount` is true.
fn linked_owner_with_topology(
    board: &LinkPositions,
    (self_replica_id, replica_count): (u8, u8),
    members: Option<ReplicaSet>,
    mount: bool,
) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: IggyByteSize::from(SEGMENT_BYTES),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(SEGMENT_BYTES),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout::default(),
    };
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    let routes = PapayaShardsTable::new();
    let ns = namespace();
    if mount {
        let group_replica = if self_replica_id < replica_count {
            self_replica_id
        } else {
            0
        };
        let consensus = VsrConsensus::new(
            1,
            group_replica,
            replica_count,
            ns.inner(),
            Rc::clone(&bus),
            LocalPipeline::new(),
        );
        consensus.init();
        let mut partition = IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        );
        partition.register_builtin_state_machines().unwrap();
        partitions.insert(ns, partition);
    }
    routes.insert(
        ns,
        PartitionLocation::new(ShardId::new(0), LOCAL_CREATED_REVISION),
    );
    let (sender, inbox, replies) = shard_channel(0, 2, 1);
    let owner = IoTestShard::new(
        ShardIdentity::new(0, "partition-io-test".to_owned()),
        Rc::clone(&bus),
        Rc::new(NoopHost),
        single_partition_metadata(members),
        partitions,
        vec![sender],
        inbox,
        replies,
        2,
        None,
        routes,
        PartitionConsensusConfig::new(
            1,
            ReplicaTopology::new(self_replica_id, replica_count),
            Rc::clone(&bus),
        ),
        None,
        false,
        ShardMetrics::for_shard(),
    )
    .expect("valid shard wiring");
    owner.set_geo_positions(Some(GeoPositionSettings {
        origin: "dc-b".to_owned(),
        peers: Vec::new(),
        publish_interval: PUBLISH_INTERVAL,
        offset_upload_interval: None,
        resume_timeout: Duration::from_secs(3600),
        link_peers: vec![ORIGIN.to_owned()],
        link_positions: board.clone(),
    }));
    owner
}

/// A linked shadow topic of [`ORIGIN`] holding consumer group `"billing"`,
/// so each primary partition owes a `NOTE_GEO_POSITIONS` fold until committed.
fn linked_shadow_metadata_with_group() -> IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    (),
    IoTestMetadata,
    HeldSuperblock,
> {
    let mut stream = Stream::default();
    stream.shadow = Some(ShadowStream {
        origin: ORIGIN.to_owned(),
        cluster_uid: ORIGIN_CLUSTER_UID,
        stream_id: PEER_STREAM_ID,
    });
    let mut topic = Topic {
        shadow: Some(ShadowTopic {
            created_revision: PEER_CREATED_REVISION,
            deleted_at: None,
            retention: ShadowRetention::default(),
            geo_mode: GeoMode::GeoLink,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        }),
        next_consumer_group_id: GROUP_ID + 1,
        ..Default::default()
    };
    for partition_id in 0..TEST_PARTITIONS {
        topic.partitions.push(Partition::new(
            partition_id,
            IggyNamespace::new(0, 0, partition_id).inner(),
            IggyTimestamp::default(),
            LOCAL_CREATED_REVISION,
            0,
        ));
    }
    topic.consumer_groups.insert(
        GROUP_ID,
        Box::new(ConsumerGroup::new(GROUP_ID, Arc::from("billing"))),
    );
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    metadata_of(inner)
}

/// Commit every prepared op on `target` in this 1-replica test shard.
async fn commit_pending(owner: &IoTestShard, target: IggyNamespace) {
    let partitions = owner.plane.partitions();
    if let Some(partition) = partitions.get_mut_by_ns(&target) {
        let op = partition.consensus().sequencer().current_sequence();
        if op > partition.consensus().commit_max() {
            partition.consensus().advance_commit_max(op);
        }
        partition.commit_journal(partitions.config()).await;
    }
}

/// Replace `target` with a 1-replica primary in view 1 whose superblock write
/// has not landed yet (`needs_superblock_persist() == true`) while keeping
/// `state_machines_current() == true`.
fn replace_with_pending_superblock_primary(owner: &IoTestShard, target: IggyNamespace) {
    let bus = Rc::clone(&owner.bus);
    let mut consensus = VsrConsensus::new(1, 0, 1, target.inner(), bus, LocalPipeline::new());
    consensus.set_view(1);
    consensus.set_log_view(1);
    consensus.init();
    assert!(consensus.needs_superblock_persist());
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    partition.register_builtin_state_machines().unwrap();
    owner.plane.partitions().insert(target, partition);
}

/// Run a round of every log through the frames that the shard's pump would
/// take.
async fn run_round(owner: &IoTestShard) {
    let reports = scan_round(owner).await;
    for report in reports {
        owner.on_geo_positions_reported(report);
    }
}

/// Start a round of every log once the publish interval passed and let the
/// shard answer it, with the answers it sent shard 0 left to the caller.
async fn scan_round(owner: &IoTestShard) -> Vec<GeoPositionsReport> {
    compio::time::sleep(2 * PUBLISH_INTERVAL).await;
    owner.start_geo_positions_round(IggyTimestamp::now());
    let mut reports = Vec::new();
    while let Ok(frame) = owner.inbox.try_recv() {
        if let ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions(request)) = frame {
            report_geo_positions(owner, request).await;
        } else if let ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsReported(report)) = frame {
            reports.push(*report);
        }
    }
    reports
}

/// Drive a round that may propose folds, committing any prepared commands on
/// `to_commit` and running `ReportGeoPositionsFolded` once it lands.
async fn run_folding_round(owner: &IoTestShard, to_commit: &[IggyNamespace]) {
    compio::time::sleep(2 * PUBLISH_INTERVAL).await;
    owner.start_geo_positions_round(IggyTimestamp::now());
    for _ in 0..32 {
        let mut progressed = false;
        while let Ok(frame) = owner.inbox.try_recv() {
            progressed = true;
            if let ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions(request)) = frame {
                report_geo_positions(owner, request).await;
                for target in to_commit {
                    commit_pending(owner, *target).await;
                }
            } else if let ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositionsFolded {
                request,
                folded,
            }) = frame
            {
                report_folded_geo_positions(owner, &request, &folded);
            } else if let ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsReported(report)) =
                frame
            {
                owner.on_geo_positions_reported(*report);
                return;
            }
        }
        if !progressed {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    panic!("folding round did not finish");
}

/// Answer a round start as the shard's pump does.
async fn report_geo_positions(owner: &IoTestShard, request: GeoReportRequest) {
    owner
        .on_report_geo_positions(request.round, request.scope, request.followed_epoch)
        .await;
}

/// Answer a round once its folds ended, as the shard's pump does.
fn report_folded_geo_positions(
    owner: &IoTestShard,
    request: &GeoReportRequest,
    folded: &BTreeSet<FoldedPrimary>,
) {
    owner.on_report_geo_positions_folded(
        request.round,
        request.scope.as_deref(),
        request.followed_epoch,
        folded,
    );
}

/// The partitions of [`link`] that `board` answers with.
fn answered_partitions(board: &LinkPositions) -> Vec<u32> {
    let Ok(GeoPositionsResponse::Positions { partitions, .. }) = board.answer(&link(), 0, 0) else {
        panic!("the board refused the log");
    };
    partitions
        .iter()
        .map(|partition| partition.partition_id)
        .collect()
}

#[compio::test]
async fn given_a_replica_restarted_into_its_view_probe_when_a_round_ends_should_answer_not_ready_until_a_round_reads_it()
 {
    let board = LinkPositions::default();
    let owner = restarted_owner(&board);

    run_round(&owner).await;

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "the replica may lead the partition once it finds its view"
    );

    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .join(JoinMode::Init);
    run_round(&owner).await;

    assert_eq!(answered_partitions(&board), [0]);
}

#[compio::test]
async fn given_an_owned_replica_that_is_not_mounted_when_a_round_ends_should_answer_not_ready_until_a_round_reads_it()
 {
    for mounted in [None, Some(LOCAL_CREATED_REVISION + 1)] {
        let board = LinkPositions::default();
        let owner = linked_owner(&board);
        let partitions = owner.plane.partitions();
        let unbuilt = mounted.map_or_else(
            || partitions.remove(&namespace()),
            |revision| {
                partitions
                    .get_mut_by_ns(&namespace())
                    .unwrap()
                    .set_created_revision(revision);
                None
            },
        );

        run_round(&owner).await;

        assert_eq!(
            board.answer(&link(), 0, 0),
            Err(LinkPositionsNotReady),
            "boot did not mount the replica at the current revision of its partition yet, {mounted:?}"
        );

        match unbuilt {
            Some(built) => {
                partitions.insert(namespace(), built);
            }
            None => partitions
                .get_mut_by_ns(&namespace())
                .unwrap()
                .set_created_revision(LOCAL_CREATED_REVISION),
        }
        run_round(&owner).await;

        assert_eq!(answered_partitions(&board), [0], "{mounted:?}");
    }
}

#[compio::test]
async fn given_an_owned_replica_that_recovery_refused_when_a_round_ends_should_answer_without_it() {
    let board = LinkPositions::default();
    let owner = linked_owner(&board);
    owner
        .plane
        .partitions()
        .refuse(namespace(), LOCAL_CREATED_REVISION);

    run_round(&owner).await;

    assert!(
        answered_partitions(&board).is_empty(),
        "the replica stays down until a repair, and the partition's primary answers for it"
    );
}

#[compio::test]
async fn given_storage_under_verification_when_a_round_ends_should_answer_not_ready_until_a_round_reads_it()
 {
    let board = LinkPositions::default();
    let owner = linked_owner(&board);
    let frontier = Arc::clone(owner.plane.metadata().applied_frontier());
    frontier.begin_storage_verification();

    run_round(&owner).await;

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "the replica may hold what the cluster lost"
    );

    frontier.finish_storage_verification(owner.bus.monotonic_now());
    run_round(&owner).await;

    assert_eq!(answered_partitions(&board), [0]);
}

#[compio::test]
async fn given_a_linked_topic_applied_while_a_round_runs_when_it_ends_should_answer_not_ready_until_a_round_reads_it()
 {
    let board = LinkPositions::default();
    let mut owner = linked_owner(&board);
    let linked = std::mem::replace(
        &mut owner.plane.inner_mut().0,
        metadata_of(StreamsInner::default()),
    );

    let reports = scan_round(&owner).await;
    owner.plane.inner_mut().0 = linked;
    for report in reports {
        owner.on_geo_positions_reported(report);
    }

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "the shard did not scan the log"
    );

    run_round(&owner).await;

    assert_eq!(answered_partitions(&board), [0]);
}

#[compio::test]
async fn given_an_in_flight_command_when_a_round_ends_should_answer_not_ready_until_it_finishes() {
    let board = LinkPositions::default();
    let mut owner = linked_owner(&board);
    owner.plane.inner_mut().0 = linked_shadow_metadata_with_group();

    // Start an uncommitted fold so the partition is in_flight during round 1.
    owner.on_note_geo_positions(namespace()).await;
    run_round(&owner).await;

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "an in-flight command has not committed its positions yet"
    );

    commit_pending(&owner, namespace()).await;
    compio::time::sleep(Duration::from_millis(5)).await;
    run_round(&owner).await;

    let Ok(GeoPositionsResponse::Positions { partitions, .. }) = board.answer(&link(), 0, 0) else {
        panic!("the board refused the log after the in-flight fold finished");
    };
    assert_eq!(partitions.len(), 1);
    assert_eq!(partitions[0].partition_id, 0);
    assert_eq!(partitions[0].entries.len(), 1);
}

#[compio::test]
async fn given_a_refused_fold_when_a_round_ends_should_answer_not_ready_until_a_fold_commits() {
    let board = LinkPositions::default();
    let mut owner = linked_owner(&board);
    // Pending superblock write keeps state_machines_current() true while
    // refusing NOTE_GEO_POSITIONS with TransientNotAccepted; a topic group
    // needs a fold even without a committed offset.
    replace_with_pending_superblock_primary(&owner, namespace());
    owner.plane.inner_mut().0 = linked_shadow_metadata_with_group();

    run_folding_round(&owner, &[]).await;

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "a refused fold must not latch the log ready with empty positions"
    );

    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_by_ns(&namespace()).unwrap();
        let consensus = partition.consensus();
        consensus.mark_superblock_durable(consensus.view(), consensus.log_view());
    }

    run_folding_round(&owner, &[namespace()]).await;

    let Ok(GeoPositionsResponse::Positions { partitions, .. }) = board.answer(&link(), 0, 0) else {
        panic!("the board refused the log after the fold committed");
    };
    assert_eq!(partitions.len(), 1);
    assert_eq!(partitions[0].partition_id, 0);
    assert_eq!(partitions[0].entries.len(), 1);
}

#[compio::test]
async fn given_a_sibling_partition_becoming_primary_mid_round_when_it_has_unfolded_commits_should_answer_not_ready_until_a_round_folds_it()
 {
    let board = LinkPositions::default();
    let mut owner = linked_owner(&board);
    owner.plane.inner_mut().0 = linked_shadow_metadata_with_group();
    let sibling = IggyNamespace::new(0, 0, 1);
    {
        let partitions = owner.plane.partitions();
        let second = partitions.get_mut_by_ns(&sibling).unwrap();
        second.register_builtin_state_machines().unwrap();
        second.consensus().join(JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        });
    }

    // Pass 1 folds partition 0 while partition 1 is still probing.
    compio::time::sleep(2 * PUBLISH_INTERVAL).await;
    owner.start_geo_positions_round(IggyTimestamp::now());
    let Some(ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions(request))) =
        owner.inbox.try_recv().ok()
    else {
        panic!("expected round start frame");
    };
    report_geo_positions(&owner, request).await;
    commit_pending(&owner, namespace()).await;
    // Partition 1 becomes primary with unfolded commits before pass 2 collects.
    owner
        .plane
        .partitions()
        .get_by_ns(&sibling)
        .unwrap()
        .consensus()
        .join(JoinMode::Init);

    for _ in 0..32 {
        if let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositionsFolded {
            request,
            folded,
        })) = owner.inbox.try_recv()
        {
            report_folded_geo_positions(&owner, &request, &folded);
            break;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    let Some(ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsReported(report))) =
        owner.inbox.try_recv().ok()
    else {
        panic!("expected round report");
    };
    owner.on_geo_positions_reported(*report);

    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "partition 1 became primary mid-round and has not folded its commit yet"
    );

    run_folding_round(&owner, &[namespace(), sibling]).await;

    assert_eq!(answered_partitions(&board), [0, 1]);
}

#[compio::test]
async fn given_a_dynamically_joined_node_outside_an_all_nodes_topic_when_a_round_ends_should_answer_without_waiting()
 {
    let board = LinkPositions::default();
    let owner = linked_owner_with_topology(&board, (3, 3), None, false);

    run_round(&owner).await;

    assert!(
        answered_partitions(&board).is_empty(),
        "a dynamically joined node outside 0..replica_count never mounts members==None partitions"
    );
}

#[compio::test]
async fn given_a_multi_replica_backup_when_joining_a_running_view_should_answer_without_waiting_for_transfer()
 {
    let board = LinkPositions::default();
    let owner = linked_owner_with_topology(&board, (1, 3), None, true);
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .join(JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        });

    run_round(&owner).await;
    assert_eq!(
        board.answer(&link(), 0, 0),
        Err(LinkPositionsNotReady),
        "a probing backup may still become primary"
    );

    // View 0 is led by replica 0, so replica 1 is a normal follower.
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .join(JoinMode::Init);
    run_round(&owner).await;
    assert!(
        answered_partitions(&board).is_empty(),
        "a normal backup lets the partition primary answer for it"
    );

    // A normal follower running state transfer still has a primary on another node.
    let transfer_board = LinkPositions::default();
    let transfer_owner = linked_owner_with_topology(&transfer_board, (1, 3), None, true);
    transfer_owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .begin_state_transfer_await();
    run_round(&transfer_owner).await;
    assert!(
        answered_partitions(&transfer_board).is_empty(),
        "a normal follower in state transfer must not block the log"
    );
}

#[compio::test]
async fn given_a_replica_requiring_state_transfer_when_a_round_ends_should_answer_without_it() {
    let board = LinkPositions::default();
    let owner = linked_owner_with_topology(&board, (1, 3), None, true);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().to_str().unwrap();
    partitions::state_transfer::mark_materialization_missing(path, LOCAL_CREATED_REVISION)
        .await
        .unwrap();
    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.set_partition_dir(path.to_owned());
        Box::pin(partition.open_persistence()).await.unwrap();
        assert!(partition.requires_state_transfer());
    }

    run_round(&owner).await;

    assert!(
        answered_partitions(&board).is_empty(),
        "a copy missing local data cannot lead and must not block the log"
    );
}

#[compio::test]
async fn given_a_mounted_copy_outside_committed_members_when_a_round_ends_should_answer_without_it()
{
    let board = LinkPositions::default();
    let members = ReplicaSet::new(&[1, 2, 3]).expect("valid replica set");
    let owner = linked_owner_with_topology(&board, (0, 3), Some(members), true);
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .consensus()
        .join(JoinMode::ProbeAsBackup {
            await_state_transfer: true,
        });

    run_round(&owner).await;

    assert!(
        answered_partitions(&board).is_empty(),
        "a staging learner or retained donor outside committed members must not block the log"
    );
}
