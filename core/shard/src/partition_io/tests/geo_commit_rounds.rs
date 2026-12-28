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

use super::geo_commits::{GROUP, STORED_OFFSET, group_store};
use super::object_deletes::layout;
use super::segment_uploads::{namespace, pumped};
use super::*;
use crate::geo_commits::COMMIT_HOLD_TIMEOUT;
use crate::geo_link_positions::LinkPositions;
use crate::geo_positions::GeoPositionSettings;
use crate::shards_table::PartitionShards;
use crate::{ShardMesh, shard_mesh_channels};
use iggy_binary_protocol::ConsumerGroupOwner;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_common::{GeoMode, TopicType};
use iggy_object_store::{
    InlineTierExecutor, MemoryStore, ObjectStore, PositionHolder, PositionValue, PositionsObject,
};
use metadata::stm::consumer_group::ConsumerGroup;
use partitions::{ExecutorTopicObjects, TopicObjects};

/// The shards of the node.
const SHARDS: u16 = 2;

/// The shard that owns every partition of the node.
const PARTITION_SHARD: u16 = 1;

/// The revision that the test owner's metadata and routes give the
/// partitions here.
const CREATED_REVISION: u64 = 1;

/// The metadata op that installs the client of [`group_store`] as the
/// owner of the partition for the group [`GROUP`].
const OWNER_METADATA_OP: u64 = 1;

/// The node's store of positions, in memory.
type StoredPositions = ExecutorTopicObjects<InlineTierExecutor<MemoryStore>>;

/// Shard [`PARTITION_SHARD`] of a node that keeps its partitions off shard
/// 0, the primary of the partitions of a geo topic of this cluster with the
/// group [`GROUP`], and the store it puts the positions in. It holds the
/// replies of the offset stores that groups send themselves until a round
/// stores their positions. Nothing drains the inboxes of shard 0, which stay
/// in the returned mesh, as while a metadata checkpoint holds it.
fn partition_shard() -> (IoTestShard, Rc<StoredPositions>, ShardMesh) {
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
    let stored = Rc::new(ExecutorTopicObjects::new(
        InlineTierExecutor::new(MemoryStore::new()),
        layout(),
    ));
    owner.set_topic_objects(Some(Rc::clone(&stored) as Rc<dyn TopicObjects>));
    (owner, stored, (senders, inboxes, reply_inboxes))
}

/// Commit messages to the partition [`namespace`] through `offset`, each
/// from a client of its own that is not the client of [`group_store`].
async fn populate_through(owner: &IoTestShard, offset: u64) {
    for request in 2..=offset + 2 {
        let (reply, committed) = consensus::oneshot_channel();
        owner
            .plane
            .partitions()
            .on_request_with_reply(dispatched(send_request(namespace(), request)), Some(reply))
            .await;
        let committed: Message<ReplyHeader> = committed.await.unwrap().try_into_typed().unwrap();
        assert_eq!(
            committed.header().status,
            0,
            "the send of message {request}"
        );
    }
}

/// Install the client of [`group_store`] as the owner of the partition
/// [`namespace`] for the group [`GROUP`], as the metadata plane does once
/// the client joins, so the partition takes the group's offset store. It
/// returns once the partition applied the install, because until then the
/// partition refuses the group's offsets as transient.
async fn install_store_owner(owner: &IoTestShard) {
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: CREATED_REVISION,
        group_id: u64::from(GROUP),
        owner: ConsumerGroupOwner {
            client_id: 1,
            session: 1,
            generation: 1,
        },
        metadata_op: OWNER_METADATA_OP,
    };
    let body = installation.to_bytes();
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(size);
    message.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
    let message = message.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::InstallConsumerGroupOwner,
            client: u128::MAX,
            session: 1,
            request: installation.metadata_op,
            group: namespace().inner(),
            size: u32::try_from(size).unwrap(),
            partition_incarnation: CREATED_REVISION,
            metadata_watermark: installation.metadata_op,
            ..Default::default()
        };
    });
    let (reply, installed) = consensus::oneshot_channel();
    owner
        .plane
        .partitions()
        .on_request_with_reply(message, Some(reply))
        .await;
    let installed: Message<ReplyHeader> = installed.await.unwrap().try_into_typed().unwrap();
    assert_eq!(
        installed.header().status,
        0,
        "the install of the group's owner"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while owner
        .plane
        .partitions()
        .with_partition(&namespace(), |partition| {
            partition.installed_consumer_group_owner(&installation)
        })
        .flatten()
        .is_none()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the partition never applied the install of the group's owner"
        );
        compio::time::sleep(TASK_POLL_INTERVAL).await;
    }
}

/// `request` as a shard of the node dispatches it here: at the revision
/// [`CREATED_REVISION`] of the partition, from a client that saw
/// [`OWNER_METADATA_OP`] through a node that applied it.
fn dispatched(request: Message<RoutedRequestHeader>) -> Message<RoutedRequestHeader> {
    request.transmute_header(|old, header: &mut RoutedRequestHeader| {
        *header = old;
        header.partition_incarnation = CREATED_REVISION;
        header.minimum_metadata_op = OWNER_METADATA_OP;
        header.metadata_watermark = OWNER_METADATA_OP;
    })
}

/// The position of the group [`GROUP`] on the partition [`namespace`] in
/// the node's object of its log, `None` without one.
async fn stored_position(stored: &StoredPositions) -> Option<PositionValue> {
    let store = stored.executor().store();
    let prefix = layout().positions_prefix();
    let key = store
        .keys()
        .into_iter()
        .find(|key| key.starts_with(&prefix))?;
    let bytes = store.get_range(&key, 0..u64::MAX).await.unwrap().bytes;
    let object = PositionsObject::decode(&bytes).unwrap();
    let partition_id = u32::try_from(namespace().partition_id()).unwrap();
    object
        .partitions
        .get(&partition_id)?
        .get(&PositionHolder::Group("billing".to_owned()))
        .map(|position| position.value)
}

#[compio::test]
async fn given_a_node_that_keeps_partitions_off_shard_0_when_shard_0_stalls_should_answer_the_held_store_of_another_shard()
 {
    let (owner, stored, (_, stalled, _)) = partition_shard();

    let (answer, position) = pumped(&owner, async {
        populate_through(&owner, STORED_OFFSET).await;
        install_store_owner(&owner).await;
        let (reply, replies) = channel(1);
        owner
            .submit_direct_send(dispatched(group_store()), reply)
            .await;
        let deadline = std::time::Instant::now() + COMMIT_HOLD_TIMEOUT + Duration::from_secs(2);
        let answer = loop {
            if let Ok(answer) = replies.try_recv() {
                break answer;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the held store got no answer"
            );
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        };
        (answer, stored_position(&stored).await)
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
    assert_eq!(
        position,
        Some(PositionValue::Offset(STORED_OFFSET)),
        "the store is answered once the node's object holds the offset it stored"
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
