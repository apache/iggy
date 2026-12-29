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

use std::collections::{BTreeMap, BTreeSet};

use super::geo_commits::{GROUP, STORED_OFFSET, group_store};
use super::object_deletes::layout;
use super::segment_uploads::{namespace, pumped};
use super::*;
use crate::geo_commits::COMMIT_HOLD_TIMEOUT;
use crate::geo_link_positions::LinkPositions;
use crate::geo_positions::{GeoPositionSettings, GeoPositionsReport};
use crate::shards_table::PartitionShards;
use crate::{ShardMesh, shard_mesh_channels};
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::{AckLevel, ConsumerGroupOwner, WireConsumer, WireIdentifier};
use iggy_common::{ConsumerKind, GeoMode, TopicType};
use iggy_object_store::{
    GeoLog, GeoPosition, InlineTierExecutor, MemoryStore, ObjectStore, PositionHolder,
    PositionValue, PositionsKey, PositionsObject,
};
use metadata::stm::consumer_group::ConsumerGroup;
use partitions::{ExecutorTopicObjects, TopicObjects};

/// The shards of the node: shard 0 is stalled, shard 1 runs the position
/// rounds, and shard 2 owns the partition and holds consumer offset stores.
const SHARDS: u16 = 3;

/// The lowest shard that owns partitions when `skip_shard_zero_for_partitions`
/// is on, which organizes the position rounds.
const ROUND_SHARD: u16 = 1;

/// A non-round shard that owns the partition [`namespace`] and holds the
/// offset stores of its consumers.
const PARTITION_SHARD: u16 = 2;

/// The revision that the test owner's metadata and routes give the
/// partitions here.
const CREATED_REVISION: u64 = 1;

/// The metadata op that installs the client of [`group_store`] as the
/// owner of the partition for the group [`GROUP`].
const OWNER_METADATA_OP: u64 = 1;

/// The node's store of positions, in memory.
type StoredPositions = ExecutorTopicObjects<InlineTierExecutor<MemoryStore>>;

/// Build shard `shard_id` inside a [`SHARDS`]-shard node that keeps its
/// partitions off shard 0, mounting [`namespace`] only when `owns_partition`
/// is true.
fn node_shard(
    shard_id: u16,
    owns_partition: bool,
    senders: &[TaggedSender],
    inbox: Receiver<ShardFrame>,
    reply_inbox: Receiver<ShardFrame>,
    stored: &Rc<StoredPositions>,
) -> IoTestShard {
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
        Some((ShardId::new(shard_id), partitions::TransferSlots::new(1))),
    );
    owner.id = shard_id;
    owner.senders = senders.to_vec();
    owner.partition_shards = PartitionShards::new(SHARDS, true);
    owner.inbox = inbox;
    owner.reply_inbox = reply_inbox;
    {
        let partitions = owner.plane.partitions();
        if owns_partition {
            let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
            partition.set_created_revision(CREATED_REVISION);
            // Only the offset stores of a partition that keeps the long-term
            // log, as a geo topic outside the `geo_link` mode does, or that
            // follows a peer's, wait for a round.
            partition.set_runtime_options(TopicRuntimeOptions {
                long_term_log: true,
                ..Default::default()
            });
            partition.register_builtin_state_machines().unwrap();
        } else {
            for partition_id in 0..TEST_PARTITIONS {
                let _ = partitions.remove(&IggyNamespace::new(0, 0, partition_id));
            }
        }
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
    owner.set_topic_objects(Some(Rc::clone(stored) as Rc<dyn TopicObjects>));
    owner
}

/// Shard [`ROUND_SHARD`] and shard [`PARTITION_SHARD`] of a 3-shard node that
/// keeps its partitions off shard 0, with shard 0's inbox left unread in the
/// returned mesh as while a metadata checkpoint holds it.
fn three_shard_node() -> (IoTestShard, IoTestShard, Rc<StoredPositions>, ShardMesh) {
    let (senders, mut inboxes, mut reply_inboxes) = shard_mesh_channels(SHARDS, 64, 64);
    let stored = Rc::new(ExecutorTopicObjects::new(
        InlineTierExecutor::new(MemoryStore::new()),
        layout(),
    ));
    let round_index = usize::from(ROUND_SHARD);
    let partition_index = usize::from(PARTITION_SHARD);
    let round_shard = node_shard(
        ROUND_SHARD,
        false,
        &senders,
        inboxes[round_index].take().expect("round shard inbox"),
        reply_inboxes[round_index]
            .take()
            .expect("round shard reply inbox"),
        &stored,
    );
    let partition_shard = node_shard(
        PARTITION_SHARD,
        true,
        &senders,
        inboxes[partition_index]
            .take()
            .expect("partition shard inbox"),
        reply_inboxes[partition_index]
            .take()
            .expect("partition shard reply inbox"),
        &stored,
    );
    (
        round_shard,
        partition_shard,
        stored,
        (senders, inboxes, reply_inboxes),
    )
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

/// A `StoreConsumerOffset` from the client of [`group_store`] storing `offset`
/// under `request`.
fn group_store_at(offset: u64, request: u64) -> Message<RoutedRequestHeader> {
    let body = StoreConsumerOffsetRequest {
        consumer: WireConsumer {
            kind: ConsumerKind::ConsumerGroup.as_code(),
            id: WireIdentifier::Numeric(GROUP),
        },
        stream_id: WireIdentifier::Numeric(0),
        topic_id: WireIdentifier::Numeric(0),
        partition_id: Some(0),
        offset,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let size = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(size);
    message.as_mut_slice()[header_size..].copy_from_slice(&body);
    message.transmute_header(|_, header: &mut RoutedRequestHeader| {
        header.command = Command::Request;
        header.operation = Operation::StoreConsumerOffset;
        header.client = 1;
        header.session = 1;
        header.request = request;
        header.group = namespace().inner();
        header.size = u32::try_from(size).unwrap();
    })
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

/// Submit `request` on `owner` and wait for its held reply, returning the
/// reply status.
async fn submit_and_await_status(
    owner: &IoTestShard,
    request: Message<RoutedRequestHeader>,
) -> u32 {
    let (reply, replies) = channel(1);
    owner.submit_direct_send(dispatched(request), reply).await;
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
    answer
        .unwrap()
        .try_into_typed::<ReplyHeader>()
        .unwrap()
        .header()
        .status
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

/// Shard 0 of the node of [`three_shard_node`], built on the inboxes that
/// the mesh kept for it.
fn shard_zero_of(
    (senders, inboxes, reply_inboxes): &mut ShardMesh,
    stored: &Rc<StoredPositions>,
) -> IoTestShard {
    node_shard(
        0,
        false,
        senders,
        inboxes[0].take().expect("shard 0 inbox"),
        reply_inboxes[0].take().expect("shard 0 reply inbox"),
        stored,
    )
}

/// The object of `replica` for the log of [`namespace`], as shard 0 lists it
/// in the bucket after a restart.
fn own_object(replica: u8) -> PositionsObject {
    PositionsObject {
        key: PositionsKey {
            log: GeoLog {
                origin: "dc-a".to_owned(),
                stream_id: 0,
                topic_id: 0,
                created_revision: CREATED_REVISION,
            },
            replica,
        },
        published_at: 0,
        partitions: BTreeMap::from([(
            0,
            BTreeMap::from([(
                PositionHolder::Group("billing".to_owned()),
                GeoPosition {
                    reset: 0,
                    value: PositionValue::Offset(STORED_OFFSET),
                },
            )]),
        )]),
        forgotten: BTreeMap::new(),
    }
}

/// The report of `shard` to `round` that names `crowded` and nothing else.
fn crowded_report(round: u64, shard: u16, crowded: Vec<IggyNamespace>) -> GeoPositionsReport {
    GeoPositionsReport {
        round,
        shard,
        partitions: Vec::new(),
        followed: Vec::new(),
        carries_held_commits: false,
        linked: Vec::new(),
        linked_followed: Vec::new(),
        crowded,
        followed_markers: Vec::new(),
        read_links: BTreeSet::new(),
    }
}

#[compio::test]
async fn given_a_node_that_keeps_partitions_off_shard_0_when_shard_0_stalls_should_answer_the_held_store_of_another_shard()
 {
    let (round_shard, partition_shard, stored, (_, stalled, _)) = three_shard_node();
    let next_offset = STORED_OFFSET + 1;

    let ((first_status, first_position), (second_status, second_position)) = pumped(
        &round_shard,
        pumped(&partition_shard, async {
            populate_through(&partition_shard, next_offset).await;
            install_store_owner(&partition_shard).await;

            // First store starts a round directly via GeoCommitsWaiting on
            // shard 1, exercising cross-shard reporting and notification for
            // shard 2 while shard 0 is stalled.
            let first_status = submit_and_await_status(&partition_shard, group_store()).await;
            let first_position = stored_position(&stored).await;

            // Second store arrives inside the 50 ms offset_upload_interval,
            // so only shard 1's tick_geo_positions starts the next round.
            let second_status =
                submit_and_await_status(&partition_shard, group_store_at(next_offset, 2)).await;
            let second_position = stored_position(&stored).await;

            (
                (first_status, first_position),
                (second_status, second_position),
            )
        }),
    )
    .await;

    assert_eq!(
        first_status, 0,
        "a round of the shards that own partitions stores the position"
    );
    assert_eq!(
        first_position,
        Some(PositionValue::Offset(STORED_OFFSET)),
        "the store is answered once the node's object holds the offset it stored"
    );
    assert_eq!(
        second_status, 0,
        "the round shard's tick starts the next paced round"
    );
    assert_eq!(
        second_position,
        Some(PositionValue::Offset(next_offset)),
        "the paced round stores the follow-up offset"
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
                        | LifecycleFrame::GeoPositionsPublished { .. }
                        | LifecycleFrame::GeoPositionsStored(_)
                )
            ),
            "shard 0 takes no part in the rounds"
        );
    }
}

#[compio::test]
async fn given_shard_0_when_partitions_skip_shard_0_should_start_no_geo_position_rounds() {
    let (senders, mut inboxes, mut reply_inboxes) = shard_mesh_channels(SHARDS, 64, 64);
    let stored = Rc::new(ExecutorTopicObjects::new(
        InlineTierExecutor::new(MemoryStore::new()),
        layout(),
    ));
    let shard_zero = node_shard(
        0,
        false,
        &senders,
        inboxes[0].take().expect("shard 0 inbox"),
        reply_inboxes[0].take().expect("shard 0 reply inbox"),
        &stored,
    );

    shard_zero.tick_geo_positions();
    shard_zero.start_geo_positions_round(IggyTimestamp::now());
    shard_zero.on_geo_commits_waiting(vec![(0, 0)]);

    for inbox in inboxes.into_iter().flatten() {
        assert!(
            inbox.try_recv().is_err(),
            "shard 0 must not broadcast round frames when partitions skip shard 0"
        );
    }
    assert!(
        shard_zero.inbox.try_recv().is_err(),
        "shard 0 must not enqueue round frames to itself"
    );
}

#[compio::test]
async fn given_rounds_off_shard_0_when_shard_0_lists_the_own_objects_should_seed_the_round_shard_once()
 {
    let (round_shard, _partition_shard, stored, mut mesh) = three_shard_node();
    let shard_zero = shard_zero_of(&mut mesh, &stored);
    let object = own_object(shard_zero.partition_consensus.self_replica_id);

    shard_zero.seed_own_positions(std::iter::once(("etag-1", &object)));
    shard_zero.seed_own_positions(std::iter::once(("etag-1", &object)));

    let Ok(ShardFrame::Lifecycle(LifecycleFrame::OwnGeoPositionsListed(listed))) =
        round_shard.inbox.try_recv()
    else {
        panic!("shard 0 hands the round shard the own objects it listed");
    };
    assert!(
        round_shard.inbox.try_recv().is_err(),
        "an object that shard 0 handed already is not handed again"
    );
    assert_eq!(listed.len(), 1);
    round_shard.on_own_geo_positions_listed(&listed);

    round_shard.start_geo_positions_round(IggyTimestamp::now());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions(request))) =
        round_shard.inbox.try_recv()
    else {
        panic!("the round shard asks itself for its positions");
    };
    assert_eq!(
        request.followed_epoch, 1,
        "the shards report the partitions they follow again against the seeded objects"
    );
}

#[compio::test]
async fn given_rounds_off_shard_0_when_a_round_finds_a_crowded_partition_should_hand_it_to_shard_0()
{
    let (round_shard, _partition_shard, stored, mut mesh) = three_shard_node();
    let shard_zero = shard_zero_of(&mut mesh, &stored);

    round_shard.start_geo_positions_round(IggyTimestamp::now());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReportGeoPositions(request))) =
        round_shard.inbox.try_recv()
    else {
        panic!("the round shard asks itself for its positions");
    };
    round_shard.on_geo_positions_reported(crowded_report(request.round, ROUND_SHARD, Vec::new()));
    round_shard.on_geo_positions_reported(crowded_report(
        request.round,
        PARTITION_SHARD,
        vec![namespace()],
    ));

    let crowded = std::iter::from_fn(|| shard_zero.inbox.try_recv().ok())
        .find_map(|frame| {
            if let ShardFrame::Lifecycle(LifecycleFrame::GeoCrowdedPartitions(crowded)) = frame {
                Some(crowded)
            } else {
                None
            }
        })
        .expect("the round shard hands shard 0 the crowded partitions");
    assert_eq!(crowded, BTreeSet::from([namespace()]));
    assert!(shard_zero.crowded_geo_partitions().is_empty());
    shard_zero.on_geo_crowded_partitions(crowded);
    assert_eq!(
        *shard_zero.crowded_geo_partitions(),
        BTreeSet::from([namespace()]),
        "shard 0 hands out the peers' positions with the partitions that the round found crowded"
    );
}
