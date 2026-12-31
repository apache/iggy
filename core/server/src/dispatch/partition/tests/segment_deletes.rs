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

use super::*;
use metadata::stm::stream::Partition;

#[compio::test]
async fn given_unapplied_history_when_resolving_segment_deletes_should_retry() {
    const CLIENT: u128 = 1;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (namespace, created_revision) = create_segment_delete_topic(&shard);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let body = DeleteSegmentsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        segments_count: 1,
    }
    .to_bytes();
    let request = request_message(Operation::DeleteSegments, CLIENT, 1, 1, &body);
    let stale_revision = created_revision.wrapping_sub(1);
    for (up_to_offset, revision, lagging) in [
        (Some(7), stale_revision, false),
        (None, stale_revision, false),
        (Some(7), created_revision, true),
        (None, created_revision, true),
    ] {
        let owner = async {
            answer_segment_delete_primary(&owner_inbox, 0).await;
            let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                namespace: resolved,
                read: PartitionRead::ResolveSegmentDeleteOffset { count: 1 },
                reply,
                ..
            }) = owner_inbox.recv().await.unwrap()
            else {
                panic!("segment deletion must read its owner");
            };
            assert_eq!(resolved, namespace);
            reply
                .try_send(PartitionReadReply::SegmentDeleteOffset {
                    up_to_offset,
                    lagging,
                    created_revision: revision,
                })
                .unwrap();
        };
        let (result, ()) = futures::join!(
            resolve_delete_segments_truncate(&shard, request.header(), CLIENT, 1, &body),
            owner,
        );
        assert!(
            matches!(result, Err(IggyError::TransientNotAccepted)),
            "offset {up_to_offset:?} from revision {stale_revision} must retry before submission"
        );
    }
}

#[compio::test]
async fn given_split_primaries_when_deleting_segments_should_resolve_on_partition_primary() {
    for (kind, offset, watermark) in [
        (SegmentDeleteKind::Resolved, 0, None),
        (SegmentDeleteKind::FirstOffset, 0, Some(0)),
        (SegmentDeleteKind::Resolved, 17, Some(17)),
    ] {
        Box::pin(assert_remote_segment_delete(kind, offset, watermark)).await;
    }
}

async fn assert_remote_segment_delete(
    kind: SegmentDeleteKind,
    offset: u64,
    watermark: Option<u64>,
) {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 3, 1);
    let (namespace, created_revision) = create_segment_delete_topic(&shard);
    let (sender, inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let body = DeleteSegmentsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        segments_count: 2,
    }
    .to_bytes();
    let request = request_message(Operation::DeleteSegments, 1, 1, 1, &body);
    let peer = async {
        answer_segment_delete_primary(&inbox, 1).await;
        while bus.replica_sends.borrow().is_empty() {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let (target, query) = bus.sole_replica_send::<SegmentDeleteHeader>();
        assert_eq!(target, 1);
        assert_eq!(query.namespace, namespace.inner());
        assert_eq!(query.created_revision, created_revision);
        assert_eq!(query.segments_count, 2);
        query.validate().unwrap();
        query.verify_frame().unwrap();
        for revision in [created_revision + 1, created_revision] {
            let reply = Message::<SegmentDeleteHeader>::new(size_of::<SegmentDeleteHeader>())
                .transmute_header(|_, header| {
                    *header = SegmentDeleteHeader {
                        replica: 1,
                        kind,
                        created_revision: revision,
                        up_to_offset: offset,
                        ..query
                    };
                    header.seal();
                });
            let reply = MessageBag::try_from(reply.into_generic()).unwrap();
            assert_eq!(reply.routing().1, server_common::sharding::METADATA_GROUP);
            shard.on_message(reply).await;
        }
    };
    let (resolved, ()) = futures::join!(
        resolve_delete_segments_truncate(&shard, request.header(), 1, 1, &body),
        peer,
    );
    let resolved = resolved.unwrap();
    let truncate = TruncatePartitionRequest::decode_from(request_body(&resolved)).unwrap();
    assert_eq!(truncate.up_to_offset, offset);
    assert_eq!(truncate.delete_first_offset, watermark == Some(0));
    assert_eq!(truncate.expected_history, Some(created_revision));
    let stm = &shard.plane.metadata().mux_stm;
    assert_eq!(
        stm.update(prepare_message(
            Operation::TruncatePartition,
            1,
            1,
            request_body(&resolved)
        ))
        .unwrap()
        .code,
        0
    );
    assert_eq!(
        stm.streams()
            .with_committed_partition(namespace, Partition::delete_watermark),
        Some(watermark)
    );
}

/// A segment delete resolves its offset on the owning shard before it
/// replies. A connection that took the id during that round trip must
/// not get the reply.
#[compio::test]
async fn given_a_segment_delete_resolving_on_its_owner_when_the_connection_is_replaced_should_not_answer_the_new_one()
 {
    const CLIENT: u128 = 1;
    const TRANSPORT: u128 = 2;
    const SESSION: u64 = 1;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (namespace, _) = create_segment_delete_topic(&shard);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let body = DeleteSegmentsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        segments_count: 1,
    }
    .to_bytes();
    let request = request_message(Operation::DeleteSegments, CLIENT, SESSION, 1, &body);
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    let owner = async {
        answer_segment_delete_primary(&owner_inbox, 0).await;
        let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. }) =
            owner_inbox.recv().await.unwrap()
        else {
            panic!("segment deletion must read its owner");
        };
        bus.reconnect_client(TRANSPORT);
        // A stale revision makes the delete answer a retryable refusal.
        reply
            .try_send(PartitionReadReply::SegmentDeleteOffset {
                up_to_offset: None,
                lagging: false,
                created_revision: created_revision.wrapping_sub(1),
            })
            .unwrap();
    };
    futures::join!(
        handle_delete_segments_request(
            &shard,
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            Some((CLIENT, SESSION)),
            &request
        ),
        owner,
    );

    assert!(
        bus.client_replies
            .borrow()
            .iter()
            .all(|(target, _)| *target != TRANSPORT),
        "a reply for a replaced connection must not reach the connection that took its id"
    );
}

#[compio::test]
async fn given_recreate_after_segment_resolution_when_committing_should_report_history_changed() {
    const CLIENT: u128 = 1;
    const REQUEST_CHECKSUM: u128 = (1 << 80) | 0x002A;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (namespace, _) = create_segment_delete_topic(&shard);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let body = DeleteSegmentsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: 0,
        segments_count: 1,
    }
    .to_bytes();
    let request = request_message(Operation::DeleteSegments, CLIENT, 1, 1, &body);
    let header = RoutedRequestHeader {
        request_checksum: REQUEST_CHECKSUM,
        ..*request.header()
    };
    for up_to_offset in [Some(7), None, Some(0)] {
        let created_revision = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        let owner = async {
            answer_segment_delete_primary(&owner_inbox, 0).await;
            let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. }) =
                owner_inbox.recv().await.unwrap()
            else {
                panic!("segment deletion must read its owner");
            };
            reply
                .try_send(PartitionReadReply::SegmentDeleteOffset {
                    up_to_offset,
                    lagging: false,
                    created_revision,
                })
                .unwrap();
            let delete = prepare_message(
                Operation::DeleteTopic,
                CLIENT,
                1,
                &DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                }
                .to_bytes(),
            );
            assert_eq!(
                shard.plane.metadata().mux_stm.update(delete).unwrap().code,
                0
            );
            complete_segment_delete_lifecycle(&shard);
            assert_eq!(
                shard
                    .plane
                    .metadata()
                    .mux_stm
                    .update(create_topic_prepare())
                    .unwrap()
                    .code,
                0
            );
        };
        let (resolved, ()) = futures::join!(
            resolve_delete_segments_truncate(&shard, &header, CLIENT, 1, &body),
            owner,
        );
        let resolved = resolved.unwrap();
        assert_eq!(resolved.header().request_checksum, REQUEST_CHECKSUM);
        let truncate = TruncatePartitionRequest::decode(request_body(&resolved))
            .unwrap()
            .0;
        assert_eq!(truncate.up_to_offset, up_to_offset.unwrap_or(0));
        assert_eq!(truncate.delete_first_offset, up_to_offset == Some(0));
        assert_eq!(truncate.expected_history, Some(created_revision));
        let reply = shard
            .plane
            .metadata()
            .mux_stm
            .update(prepare_message(
                Operation::TruncatePartition,
                CLIENT,
                1,
                &truncate.to_bytes(),
            ))
            .unwrap();
        assert_eq!(reply.code, IggyError::PartitionHistoryChanged.as_code());
        assert_eq!(
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .with_committed_partition(IggyNamespace::new(0, 0, 0), |partition| {
                    partition.deleted_up_to_offset
                }),
            Some(0)
        );
    }
}

async fn answer_segment_delete_primary(inbox: &Receiver<ShardFrame>, primary: u8) {
    let (_, reply) = primary_read(inbox).await;
    reply
        .try_send(PartitionReadReply::Primary {
            configuration_epoch: 0,
            view: 0,
            primary,
        })
        .unwrap();
}

fn complete_segment_delete_lifecycle(shard: &TestShard) {
    let metadata = shard.plane.metadata();
    let intents = metadata.mux_stm.streams().pending_lifecycles();
    assert_eq!(intents.len(), 1);
    let intent = &intents[0];
    assert_eq!(intent.partitions.len(), 1);
    let partition = &intent.partitions[0];
    let reply = metadata
        .mux_stm
        .update(prepare_message(
            Operation::CompleteLifecycle,
            1,
            1,
            &CompleteLifecycleRequest::new(
                intent.context.metadata_op,
                intent.stream_id,
                vec![LifecycleCompletion {
                    topic_id: partition.topic_id,
                    partition_id: partition.partition_id,
                    partition_op: 1,
                }],
            )
            .unwrap()
            .to_bytes(),
        ))
        .unwrap();
    assert_eq!(reply.code, 0);
    assert!(!metadata.mux_stm.streams().has_pending_lifecycles());
}

fn create_segment_delete_topic(shard: &TestShard) -> (IggyNamespace, u64) {
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("iggy", "hash");
    for prepare in [
        prepare_message(
            Operation::CreateStream,
            1,
            1,
            &CreateStreamRequest {
                name: WireName::new("stream").unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes(),
        ),
        create_topic_prepare(),
    ] {
        assert_eq!(metadata.mux_stm.update(prepare).unwrap().code, 0);
    }
    let namespace = IggyNamespace::new(0, 0, 0);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    let created_revision = metadata
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    (namespace, created_revision)
}

/// Applied again after a topic delete, it re-creates partition 0 under a
/// new `created_revision`.
fn create_topic_prepare() -> Message<PrepareHeader> {
    prepare_message(
        Operation::CreateTopicWithAssignments,
        1,
        2,
        &CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("topic").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                initial_view: 0,
                partition_id: 0,
                consensus_group_id: 1,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        }
        .to_bytes(),
    )
}
