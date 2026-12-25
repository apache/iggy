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

//! The rounds that answer the offset stores of a geo topic, on a node that
//! keeps its partitions off shard 0.

use super::geo_commits::{GROUP, group_store};
use super::object_deletes::layout;
use super::segment_uploads::{namespace, pumped};
use super::*;
use crate::geo_commits::COMMIT_HOLD_TIMEOUT;
use crate::geo_link_positions::LinkPositions;
use crate::geo_positions::GeoPositionSettings;
use crate::shards_table::PartitionShards;
use crate::{ShardMesh, shard_mesh_channels};
use consensus::build_reply_message_with;
use iggy_common::{GeoMode, TopicType};
use iggy_object_store::{InlineTierExecutor, MemoryStore};
use metadata::stm::consumer_group::ConsumerGroup;
use partitions::{ExecutorTopicObjects, TopicObjects};

/// The shards of the node.
const SHARDS: u16 = 2;

/// The shard that owns every partition of the node.
const PARTITION_SHARD: u16 = 1;

/// The revision that the test owner's metadata and routes give the
/// partitions here.
const CREATED_REVISION: u64 = 1;

/// Shard [`PARTITION_SHARD`] of a node that keeps its partitions off shard
/// 0, the primary of the partitions of a geo topic of this cluster with the
/// group [`GROUP`]. It holds the replies of the offset stores that groups
/// send themselves until a round stores their positions. Nothing drains the
/// inboxes of shard 0, which stay in the returned mesh, as while a metadata
/// checkpoint holds it.
fn partition_shard() -> (IoTestShard, ShardMesh) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _) = test_owner_with_slots(
        &bus,
        None,
        (None, None),
        |inner| {
            let topic = &mut inner
                .items
                .make_mut(0, WITHOUT_OP)
                .expect("the stream")
                .topics[0];
            topic.resolved.topic_type = TopicType::Geo;
            topic.resolved.geo_mode = Some(GeoMode::Geo);
            topic.consumer_groups.insert(
                u64::from(GROUP),
                Box::new(ConsumerGroup::new(u64::from(GROUP), Arc::from("billing"))),
            );
        },
        Some((
            ShardId::new(PARTITION_SHARD),
            partitions::TransferSlots::new(1),
        )),
    );
    let (senders, mut inboxes, mut reply_inboxes) = shard_mesh_channels(SHARDS, 64, 64);
    let own = usize::from(PARTITION_SHARD);
    owner.id = PARTITION_SHARD;
    owner.senders = senders.clone();
    owner.partition_shards = PartitionShards::new(SHARDS, true);
    owner.inbox = inboxes[own].take().expect("the shard's inbox");
    owner.reply_inbox = reply_inboxes[own].take().expect("the shard's reply inbox");
    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.set_created_revision(CREATED_REVISION);
        partition.register_builtin_state_machines().unwrap();
    }
    owner.set_geo_positions(Some(GeoPositionSettings {
        origin: "dc-a".to_owned(),
        peers: Vec::new(),
        publish_interval: Duration::from_secs(1),
        offset_upload_interval: Some(Duration::from_millis(50)),
        resume_timeout: Duration::ZERO,
        link_peers: Vec::new(),
        link_positions: LinkPositions::default(),
    }));
    owner.set_topic_objects(Some(Rc::new(ExecutorTopicObjects::new(
        InlineTierExecutor::new(MemoryStore::new()),
        layout(),
    )) as Rc<dyn TopicObjects>));
    (owner, (senders, inboxes, reply_inboxes))
}

#[compio::test]
async fn given_a_node_that_keeps_partitions_off_shard_0_when_shard_0_stalls_should_answer_the_held_store_of_another_shard()
 {
    let (owner, (_, stalled, _)) = partition_shard();
    let hold = owner
        .geo_commit_hold(&group_store())
        .expect("a group's quorum store waits for its position");
    let committed = build_reply_message_with(
        &PrepareHeader {
            operation: Operation::StoreConsumerOffset,
            ..Default::default()
        },
        0,
        |_| {},
    );
    let (reply, replies) = channel(1);
    hold.keep(committed, reply);

    let answer = pumped(&owner, async {
        let deadline = std::time::Instant::now() + COMMIT_HOLD_TIMEOUT + Duration::from_secs(2);
        loop {
            if let Ok(answer) = replies.try_recv() {
                break answer;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the held store got no answer"
            );
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
    })
    .await;

    let status = answer
        .unwrap()
        .try_into_typed::<ReplyHeader>()
        .unwrap()
        .header()
        .status;
    assert_eq!(
        status, 0,
        "a round of the shards that own partitions stores the position"
    );
    let shard_zero = stalled[0].as_ref().unwrap();
    while let Ok(frame) = shard_zero.try_recv() {
        assert!(
            !matches!(
                frame,
                ShardFrame::Lifecycle(
                    LifecycleFrame::GeoCommitsWaiting { .. }
                        | LifecycleFrame::ReportGeoPositions { .. }
                        | LifecycleFrame::GeoPositionsReported(_)
                )
            ),
            "shard 0 takes no part in the rounds"
        );
    }
}
