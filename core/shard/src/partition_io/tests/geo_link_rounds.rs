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
//! after a start, while its replicas of the log look for their view.

use super::segment_uploads::namespace;
use super::*;
use crate::geo_link_positions::{LinkLog, LinkPositions, LinkPositionsNotReady};
use crate::geo_positions::GeoPositionSettings;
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

/// A shard that just started, whose replica of the partition [`namespace`]
/// of a linked shadow topic probes for its view, and whose rounds write
/// `board`.
fn restarted_owner(board: &LinkPositions) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.plane.inner_mut().0 = linked_shadow_metadata();
    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.register_builtin_state_machines().unwrap();
        partition.consensus().join(JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        });
    }
    owner.set_geo_positions(Some(GeoPositionSettings {
        origin: "dc-b".to_owned(),
        peers: Vec::new(),
        publish_interval: Duration::from_secs(1),
        offset_upload_interval: None,
        resume_timeout: Duration::from_secs(3600),
        link_peers: vec![ORIGIN.to_owned()],
        link_positions: board.clone(),
    }));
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
    let metadata = IoTestMetadata::new((Users::default(), (inner.into(), ())));
    IggyMetadata::new(None, None, None, None, metadata, None)
}

/// Run a round of every log at `now` through the frames that the shard's
/// pump would take.
async fn run_round(owner: &IoTestShard, now: IggyTimestamp) {
    owner.start_geo_positions_round(now);
    while let Ok(frame) = owner.inbox.try_recv() {
        if let ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions { round, scope }) = frame {
            owner.on_report_geo_positions(round, scope).await;
        } else if let ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsReported(report)) = frame {
            owner.on_geo_positions_reported(*report);
        }
    }
}

#[compio::test]
async fn given_a_replica_restarted_into_its_view_probe_when_a_round_ends_should_answer_not_ready_until_a_round_reads_it()
 {
    let board = LinkPositions::default();
    let owner = restarted_owner(&board);
    let started = IggyTimestamp::now();

    run_round(&owner, started).await;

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
    run_round(&owner, IggyTimestamp::from(started.as_micros() + 2_000_000)).await;

    let Ok(GeoPositionsResponse::Positions { partitions, .. }) = board.answer(&link(), 0, 0) else {
        panic!("a round read the partition that the node leads now");
    };
    assert_eq!(
        partitions
            .iter()
            .map(|partition| partition.partition_id)
            .collect::<Vec<_>>(),
        [0]
    );
}
