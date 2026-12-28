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

use super::segment_uploads::namespace;
use super::*;
use crate::geo_link_positions::{LinkLog, LinkPositions, LinkPositionsNotReady};
use crate::geo_positions::{GeoPositionSettings, GeoPositionsReport};
use consensus::JoinMode;
use iggy_binary_protocol::responses::consumer_offsets::GeoPositionsResponse;
use iggy_common::GeoMode;
use iggy_object_store::GeoLog;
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
        if let ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions { round, scope }) = frame {
            owner.on_report_geo_positions(round, scope).await;
        } else if let ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsReported(report)) = frame {
            reports.push(*report);
        }
    }
    reports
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

    frontier.finish_storage_verification();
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
