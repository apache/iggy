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

#[cfg(target_os = "linux")]
#[compio::test]
async fn checkpoint_index_failure_is_returned_by_the_same_partition_tick() {
    let root = tempfile::tempdir().unwrap();
    let bus = SpyBus::default();
    let shard = test_shard(&bus, 0, 3, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    let consensus = consensus::VsrConsensus::new(
        1,
        0,
        3,
        namespace.inner(),
        bus,
        consensus::LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = partitions::IggyPartition::with_in_memory_storage(
        std::sync::Arc::new(iggy_common::PartitionStats::default()),
        consensus,
        shard.plane.partitions().config().segment_size,
    );
    partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    });
    partition.set_partition_dir(root.path().to_string_lossy().into_owned());
    let capacity = journal::partition_journal::PARTITION_WAL_BYTES_MAX;
    let (persistence, prepares) = partitions::PartitionPersistence::open_with_capacity(
        &root.path().join("prepares-0"),
        namespace.inner(),
        0,
        partitions::WalStorage::default(),
        capacity,
        false,
    )
    .await
    .unwrap();
    partition
        .open_persistence_with_recovered(
            capacity,
            std::time::Duration::ZERO,
            Some((Rc::clone(&persistence), prepares)),
        )
        .await
        .unwrap();

    let mut messages = server_common::send_messages::IggyMessages::with_capacity(1);
    messages.push(server_common::send_messages::IggyMessage {
        header: server_common::send_messages::IggyMessageHeader::default(),
        payload: Bytes::from_static(b"checkpoint"),
        user_headers: None,
    });
    let batch =
        server_common::send_messages::SendMessagesOwned::from_messages(namespace, &messages)
            .unwrap();
    let mut body = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut body);
    body[iggy_binary_protocol::batch::BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    let prepare = prepare_message(Operation::SendMessages, 1, 1, &body).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            header.cluster = 1;
            header.group = namespace.inner();
            header.checksum = header.identity_checksum();
        },
    );
    let checksum = prepare.header().checksum;
    persistence
        .append(prepare.clone().into_frozen(), true)
        .unwrap();
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    partition
        .log
        .journal()
        .inner
        .append(prepare.into_frozen())
        .await
        .unwrap();
    partition.log.journal_mut().info.messages_count = 1;
    partition.log.journal_mut().info.size = iggy_common::IggyByteSize::from(body.len() as u64);
    partition.consensus().sequencer().set_sequence(1);
    partition.consensus().set_last_prepare_checksum(checksum);
    partition.consensus().restore_commit_state(1, 1);
    partition.log.index_writers_mut()[0] = Some(Rc::new(
        partitions::IggyIndexWriter::new(
            "/dev/full",
            Rc::new(std::sync::atomic::AtomicU64::new(0)),
            false,
            false,
        )
        .await
        .unwrap(),
    ));
    persistence.request_checkpoint();
    assert!(partition.needs_persistence_checkpoint());
    assert!(partition.fatal().is_none());
    shard.plane.partitions().insert(namespace, partition);

    let fault = shard
        .tick_partitions(&mut Vec::new())
        .await
        .expect("the checkpoint fault must be returned in its originating sweep");
    assert_eq!(fault.namespace_raw, namespace.inner());
    assert_eq!(fault.op, 1);
    assert_eq!(fault.operation, None);
    assert_eq!(persistence.checkpoint_op(), 0);
}

/// A client that routes by view alone can name the primary of the sealed
/// source of a moved partition, so its write must not reach the partition.
/// A partition that never moved, and a client that routes by epoch, pass.
#[compio::test]
async fn given_a_moved_partition_when_a_client_routing_by_view_writes_should_refuse_it_before_any_owner()
 {
    const CLIENT: u128 = 1;
    const TRANSPORT: u128 = 91;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("iggy", "hash");
    let streams = metadata.mux_stm.streams();
    let [unmoved, moved] = [0, 1].map(|id| IggyNamespace::new(0, 0, id));
    streams.seed_namespace_on(moved, moved.inner(), 0, Durability::Persisted, &[0, 1]);
    streams.seed_partition_move(moved, 0b111, &[0, 2], 10);
    metadata.applied_frontier().advance(20);
    let write = |namespace: IggyNamespace, origin: ClientOrigin| {
        dispatch_partition_request(
            &shard,
            request_message(Operation::SendMessages, CLIENT, 1, 1, &[]),
            PartitionRequester {
                vsr_client_id: CLIENT,
                bound_session: 1,
                origin,
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            None,
            Some(namespace.inner()),
            None,
        )
    };
    let view_routing = ClientOrigin::capture(&shard.bus, TRANSPORT).routing_by_view();

    write(moved, view_routing).await;
    let (client, frame) = bus.client_replies.borrow_mut().pop().unwrap();
    let reply = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(
        &frame[..size_of::<ReplyHeader>()],
    )
    .unwrap();
    assert_eq!(
        (client, reply.status),
        (TRANSPORT, IggyError::EpochRoutesRequired.as_code())
    );
    assert!(owner_inbox.try_recv().is_err(), "no owner saw the write");

    for (namespace, origin) in [
        (unmoved, view_routing),
        (moved, ClientOrigin::capture(&shard.bus, TRANSPORT)),
    ] {
        let mut dispatched = std::pin::pin!(write(namespace, origin));
        assert!(futures::poll!(dispatched.as_mut()).is_pending());
        assert!(
            owner_inbox.try_recv().is_ok(),
            "{namespace:?} passes the gate to its owner"
        );
    }
}

#[compio::test]
async fn pre_resolved_balanced_write_keeps_its_namespace_and_admission_frontier() {
    const CLIENT: u128 = 1;
    const ADMISSION_FRONTIER: u64 = 10;
    const LATER_FRONTIER: u64 = 20;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("iggy", "hash");
    metadata
        .mux_stm
        .update(prepare_message(
            Operation::CreateStream,
            CLIENT,
            1,
            &CreateStreamRequest {
                name: WireName::new("stream").unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes(),
        ))
        .unwrap();
    metadata
        .mux_stm
        .update(prepare_message(
            Operation::CreateTopicWithAssignments,
            CLIENT,
            2,
            &CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 2,
                    name: WireName::new("topic").unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                partitions: vec![
                    CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id: 0,
                        consensus_group_id: 1,
                        members: Vec::new(),
                    },
                    CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id: 1,
                        consensus_group_id: 2,
                        members: Vec::new(),
                    },
                ],
                initial_segments_count: 1,
            }
            .to_bytes(),
        ))
        .unwrap();
    metadata.applied_frontier().advance(ADMISSION_FRONTIER);
    let wire_header = SendMessagesHeader {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitioning: WirePartitioning::Balanced,
        messages_count: 1,
    }
    .to_bytes();
    let mut body = Vec::new();
    body.extend_from_slice(&u32::try_from(wire_header.len()).unwrap().to_le_bytes());
    body.extend_from_slice(&wire_header);
    let namespace =
        resolve_partition_request_namespace(&shard, Operation::SendMessages, &body, CLIENT)
            .unwrap();
    // No route names the partition, so the dispatcher asks the owner and
    // waits. The frontier moves during that wait.
    let owner = async {
        let (_, reply) = primary_read(&owner_inbox).await;
        metadata.applied_frontier().advance(LATER_FRONTIER);
        reply
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: 0,
                view: 0,
                primary: 0,
            })
            .unwrap();
    };
    futures::join!(
        dispatch_partition_request(
            &shard,
            request_message(Operation::SendMessages, CLIENT, 1, 1, &body),
            PartitionRequester {
                vsr_client_id: CLIENT,
                bound_session: 1,
                origin: ClientOrigin::capture(&shard.bus, CLIENT),
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            None,
            Some(namespace),
            None,
        ),
        owner,
    );
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { request, .. }) =
        owner_inbox.try_recv().unwrap()
    else {
        panic!("the dispatcher must submit one partition write");
    };
    assert_eq!(
        request.header().group,
        namespace,
        "Balanced must advance once for the gate and write"
    );
    assert_eq!(
        request.header().metadata_watermark,
        ADMISSION_FRONTIER,
        "routing waits cannot promote an old binding past Logout"
    );
    assert_eq!(metadata.applied_frontier().get(), LATER_FRONTIER);
}

#[compio::test]
async fn given_poll_strategies_when_resolving_progress_should_only_order_stored_offset_dependencies()
 {
    const CONSUMER: u32 = 1;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = create_one_partition(&shard);
    let expected = Some((namespace.inner(), KIND_CONSUMER, CONSUMER as usize));
    for (strategy, reads_stored) in [
        (WirePollingStrategy::offset(0), false),
        (WirePollingStrategy::timestamp(1), false),
        (WirePollingStrategy::first(), false),
        (WirePollingStrategy::last(), false),
        (WirePollingStrategy::next(), true),
    ] {
        for auto_commit in [false, true] {
            let poll = PollMessagesRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                strategy: strategy.clone(),
                count: 1,
                auto_commit,
            };
            let deferred = DeferredPollMessagesRequest {
                poll: poll.clone(),
                wait_us: 0,
                min_count: 1,
                max_bytes: 1024 * 1024,
                request_timeout_us: 1_000_000,
            };
            for (code, body) in [
                (POLL_MESSAGES_CODE, poll.to_bytes()),
                (POLL_MESSAGES_DEFERRED_CODE, deferred.to_bytes()),
            ] {
                let mut request = request_message(Operation::NonReplicated, 1, 1, 1, &body);
                bytemuck::checked::from_bytes_mut::<RequestHeader>(
                    &mut request.as_mut_slice()[..size_of::<RequestHeader>()],
                )
                .reserved[..4]
                    .copy_from_slice(&code.to_le_bytes());
                assert_eq!(
                    progress_key(&shard, &request.into_generic()),
                    if reads_stored || auto_commit {
                        expected
                    } else {
                        None
                    },
                    "code {code}, strategy {strategy:?}, auto_commit {auto_commit}",
                );
            }
        }
    }
    let requests = [
        request_message(
            Operation::StoreConsumerOffset,
            1,
            1,
            1,
            &StoreConsumerOffsetRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                offset: 1,
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes(),
        ),
        request_message(
            Operation::DeleteConsumerOffset,
            1,
            1,
            2,
            &DeleteConsumerOffsetRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes(),
        ),
    ];
    for request in requests {
        assert_eq!(
            progress_key(&shard, &request.into_generic()),
            expected,
            "explicit writes must retain the same progress lane"
        );
    }
    let mut read = request_message(
        Operation::NonReplicated,
        1,
        1,
        3,
        &GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
        }
        .to_bytes(),
    );
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .reserved[..4]
        .copy_from_slice(&GET_CONSUMER_OFFSET_CODE.to_le_bytes());
    assert_eq!(
        progress_key(&shard, &read.into_generic()),
        expected,
        "stored-offset reads must still wait for explicit progress"
    );
}

/// The drain keys a read of a stored offset by [`progress_key`]. An
/// offset write claims its lane from the request that replicates. A read
/// can pass a write of its offset when the two lanes differ.
#[compio::test]
async fn given_an_offset_write_of_each_consumer_kind_when_rewritten_should_claim_the_lane_of_a_read_of_its_offset()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = create_one_partition(&shard);
    create_consumer_group(&shard);
    let group = || WireIdentifier::named("group").unwrap();
    for consumer in [
        WireConsumer::consumer(WireIdentifier::numeric(7)),
        WireConsumer::consumer(WireIdentifier::named("worker").unwrap()),
        WireConsumer::consumer_group(group()),
        WireConsumer::external_group(group()),
    ] {
        let mut read = request_message(
            Operation::NonReplicated,
            1,
            1,
            1,
            &GetConsumerOffsetRequest {
                consumer: consumer.clone(),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
            }
            .to_bytes(),
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&GET_CONSUMER_OFFSET_CODE.to_le_bytes());
        let read_lane = progress_key(&shard, &read.into_generic());
        assert!(read_lane.is_some(), "a read of {consumer:?} has a lane");
        let writes = [
            request_message(
                Operation::StoreConsumerOffset,
                1,
                1,
                2,
                &StoreConsumerOffsetRequest {
                    consumer: consumer.clone(),
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partition_id: Some(0),
                    offset: 1,
                    ack: iggy_binary_protocol::AckLevel::Quorum,
                }
                .to_bytes(),
            ),
            request_message(
                Operation::DeleteConsumerOffset,
                1,
                1,
                3,
                &DeleteConsumerOffsetRequest {
                    consumer: consumer.clone(),
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partition_id: Some(0),
                    ack: iggy_binary_protocol::AckLevel::Quorum,
                }
                .to_bytes(),
            ),
        ];
        for write in writes {
            let operation = write.header().operation;
            let write = maybe_rewrite_consumer_offset_request(&shard, write, namespace).unwrap();
            assert_eq!(
                offset_write_consumer(&write).map(|(kind, consumer_id)| (
                    namespace.inner(),
                    kind,
                    consumer_id
                )),
                read_lane,
                "{operation:?} of {consumer:?}"
            );
        }
    }
}

/// Dispatch resolves the namespace of an offset write, waits, and then
/// rewrites the group name to its id. Two topics that swap their names
/// during that wait must not move the write to the group of the other
/// topic. The owner of the first topic keys the offset by that id, and
/// nothing there ties the id of an external group to its name.
#[compio::test]
async fn given_topics_that_swap_names_after_the_namespace_resolved_when_rewriting_an_external_group_write_should_keep_the_group_of_its_topic()
 {
    const GROUP_OF_FIRST_TOPIC: usize = 1;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = create_one_partition(&shard);
    let mux_stm = &shard.plane.metadata().mux_stm;
    let mut op = 2;
    let mut apply = |operation, body: Bytes| {
        op += 1;
        assert_eq!(
            apply_metadata_op(mux_stm, op, operation, &body).code,
            0,
            "{operation:?} at op {op}"
        );
    };
    let create_group = |topic_id, name| {
        CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: WireName::new(name).unwrap(),
        }
        .to_bytes()
    };
    let rename_topic = |topic_id, name| {
        UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic_id),
            name: Some(WireName::new(name).unwrap()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
        .to_bytes()
    };
    apply(Operation::CreateConsumerGroup, create_group(0, "other"));
    apply(Operation::CreateConsumerGroup, create_group(0, "group"));
    apply(
        Operation::CreateTopicWithAssignments,
        CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("second").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 2,
                initial_view: 0,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        }
        .to_bytes(),
    );
    apply(Operation::CreateConsumerGroup, create_group(1, "group"));
    apply(Operation::UpdateTopicResolved, rename_topic(0, "first"));
    apply(Operation::UpdateTopicResolved, rename_topic(1, "topic"));
    let write = request_message(
        Operation::StoreConsumerOffset,
        1,
        1,
        2,
        &StoreConsumerOffsetRequest {
            consumer: WireConsumer::external_group(WireIdentifier::named("group").unwrap()),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::named("topic").unwrap(),
            partition_id: Some(0),
            offset: 1,
            ack: iggy_binary_protocol::AckLevel::Quorum,
        }
        .to_bytes(),
    );

    let write = maybe_rewrite_consumer_offset_request(&shard, write, namespace).unwrap();

    assert_eq!(
        offset_write_consumer(&write),
        Some((KIND_EXTERNAL_GROUP, GROUP_OF_FIRST_TOPIC)),
        "the name of the topic now leads to the other topic, whose group has id 0"
    );
}

#[compio::test]
async fn given_expired_metadata_when_partition_writes_name_revoked_or_missing_topics_should_refuse_before_authorization()
 {
    const READER: u32 = 1;
    let epoch = Instant::now().checked_sub(Duration::from_secs(9)).unwrap();
    let frontier = Arc::new(
        metadata::AppliedFrontier::default()
            .with_partition_freshness(epoch, Duration::from_secs(5)),
    );
    frontier.credit_partition_freshness(epoch, Duration::ZERO);
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard_with_frontier(&bus, 0, 3, 1, frontier));
    create_one_partition(&shard);
    let mut reader = create_reader_request();
    reader.permissions = None;
    assert_eq!(
        shard
            .plane
            .metadata()
            .mux_stm
            .update(prepare_message(
                Operation::CreateUser,
                0,
                3,
                &reader.to_bytes()
            ))
            .unwrap()
            .code,
        0
    );
    let mut count = 0;
    for name in ["stream", "missing"] {
        let stream = WireIdentifier::named(name).unwrap();
        let topic = WireIdentifier::named("topic").unwrap();
        let raw = [RawMessage {
            id: 1,
            origin_timestamp: 0,
            headers: None,
            payload: b"expired",
        }];
        let mut send = BytesMut::new();
        SendMessagesEncoder::encode(
            &mut send,
            &stream,
            &topic,
            &WirePartitioning::PartitionId(0),
            &raw,
        )
        .unwrap();
        let store = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(7)),
            stream_id: stream.clone(),
            topic_id: topic.clone(),
            partition_id: Some(0),
            offset: 0,
            ack: iggy_binary_protocol::AckLevel::Quorum,
        }
        .to_bytes();
        let delete = DeleteConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(7)),
            stream_id: stream,
            topic_id: topic,
            partition_id: Some(0),
            ack: iggy_binary_protocol::AckLevel::Quorum,
        }
        .to_bytes();
        for (operation, body) in [
            (Operation::SendMessages, send.freeze()),
            (Operation::StoreConsumerOffset, store),
            (Operation::DeleteConsumerOffset, delete),
        ] {
            count += 1;
            let admission = dispatch_partition_request(
                &shard,
                request_message(operation, 1, 1, count, &body),
                PartitionRequester {
                    vsr_client_id: 1,
                    bound_session: 1,
                    origin: ClientOrigin::capture(&shard.bus, 91),
                    acting_user_id: Some(READER),
                },
                None,
                None,
                None,
            )
            .await;
            assert!(matches!(admission, PartitionAdmission::Denied));
            let replies = bus.client_replies.borrow();
            let frame = &replies.last().unwrap().1;
            let status = std::mem::offset_of!(ReplyHeader, status);
            assert_eq!(
                u32::from_le_bytes(frame[status..status + 4].try_into().unwrap()),
                IggyError::TransientNotAccepted.as_code(),
                "{name} {operation:?}"
            );
        }
    }
}

#[compio::test]
async fn given_invalid_partition_writes_when_resolving_should_answer_typed_error_codes() {
    const VSR_CLIENT: u128 = 1;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    // Stream 0 / topic 0 / partition 0 committed straight into the STM, so a
    // group op resolves its namespace and reaches the group fence, which
    // runs before the routable wait.
    let md = shard.plane.metadata();
    md.mux_stm.users().ensure_root_user("iggy", "hash");
    let create_stream = CreateStreamRequest {
        name: WireName::new("stream").unwrap(),
        options: WireOptions::empty(),
    };
    md.mux_stm
        .update(prepare_message(
            Operation::CreateStream,
            VSR_CLIENT,
            1,
            &create_stream.to_bytes(),
        ))
        .unwrap();
    let create_topic = CreateTopicWithAssignmentsRequest {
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
    };
    md.mux_stm
        .update(prepare_message(
            Operation::CreateTopicWithAssignments,
            VSR_CLIENT,
            2,
            &create_topic.to_bytes(),
        ))
        .unwrap();
    // A balanced pick on a topic without partitions finds nothing to resolve.
    let create_empty_topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 0,
            name: WireName::new("empty").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 1,
    };
    md.mux_stm
        .update(prepare_message(
            Operation::CreateTopicWithAssignments,
            VSR_CLIENT,
            3,
            &create_empty_topic.to_bytes(),
        ))
        .unwrap();

    let offset_body = |operation: Operation,
                       consumer: WireConsumer,
                       stream_id: WireIdentifier,
                       topic_id: WireIdentifier| {
        if operation == Operation::StoreConsumerOffset {
            StoreConsumerOffsetRequest {
                consumer,
                stream_id,
                topic_id,
                partition_id: Some(0),
                offset: 0,
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes()
        } else {
            DeleteConsumerOffsetRequest {
                consumer,
                stream_id,
                topic_id,
                partition_id: Some(0),
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes()
        }
    };
    let mut cases = Vec::new();
    for operation in [
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
    ] {
        cases.push((operation, vec![1], IggyError::InvalidCommand));
        cases.push((
            operation,
            offset_body(
                operation,
                WireConsumer::consumer(WireIdentifier::Numeric(1)),
                WireIdentifier::Numeric(404),
                WireIdentifier::Numeric(1),
            )
            .to_vec(),
            IggyError::StreamIdNotFound(Identifier::numeric(404).unwrap()),
        ));
        // The group fence: an unknown group on a known topic answers the
        // group's own not-found code, numeric and named, not a bare
        // ResourceNotFound.
        cases.push((
            operation,
            offset_body(
                operation,
                WireConsumer::consumer_group(WireIdentifier::Numeric(999)),
                WireIdentifier::Numeric(0),
                WireIdentifier::Numeric(0),
            )
            .to_vec(),
            IggyError::ConsumerGroupIdNotFound(
                Identifier::numeric(999).unwrap(),
                Identifier::numeric(0).unwrap(),
            ),
        ));
        cases.push((
            operation,
            offset_body(
                operation,
                WireConsumer::consumer_group(WireIdentifier::named("ghost").unwrap()),
                WireIdentifier::Numeric(0),
                WireIdentifier::Numeric(0),
            )
            .to_vec(),
            IggyError::ConsumerGroupNameNotFound(
                "ghost".to_owned(),
                Identifier::numeric(0).unwrap(),
            ),
        ));
    }
    let send_body =
        |stream_id: WireIdentifier, topic_id: WireIdentifier, partitioning: WirePartitioning| {
            let metadata = SendMessagesHeader {
                stream_id,
                topic_id,
                partitioning,
                messages_count: 1,
            }
            .to_bytes();
            let mut body = Vec::with_capacity(4 + metadata.len());
            body.extend_from_slice(&u32::try_from(metadata.len()).unwrap().to_le_bytes());
            body.extend_from_slice(&metadata);
            body
        };
    let missing_stream = || IggyError::StreamIdNotFound(Identifier::numeric(404).unwrap());
    let missing_topic = || {
        IggyError::TopicIdNotFound(
            Identifier::numeric(404).unwrap(),
            Identifier::numeric(0).unwrap(),
        )
    };
    let missing_partition = || {
        IggyError::PartitionNotFound(
            99,
            Identifier::numeric(0).unwrap(),
            Identifier::numeric(0).unwrap(),
        )
    };
    cases.push((Operation::SendMessages, vec![1], IggyError::InvalidCommand));
    for (stream_id, topic_id, partitioning, expected) in [
        (404, 0, WirePartitioning::PartitionId(0), missing_stream()),
        (0, 404, WirePartitioning::PartitionId(0), missing_topic()),
        (0, 0, WirePartitioning::PartitionId(99), missing_partition()),
        (404, 0, WirePartitioning::Balanced, missing_stream()),
        (
            0,
            404,
            WirePartitioning::MessagesKey(b"key".to_vec()),
            missing_topic(),
        ),
    ] {
        cases.push((
            Operation::SendMessages,
            send_body(
                WireIdentifier::Numeric(stream_id),
                WireIdentifier::Numeric(topic_id),
                partitioning,
            ),
            expected,
        ));
    }
    cases.push((
        Operation::SendMessages,
        send_body(
            WireIdentifier::Numeric(0),
            WireIdentifier::named("empty").unwrap(),
            WirePartitioning::Balanced,
        ),
        IggyError::InvalidIdentifier,
    ));
    for partitioning in [
        WirePartitioning::Balanced,
        WirePartitioning::MessagesKey(b"key".to_vec()),
    ] {
        let mut body = send_body(
            WireIdentifier::Numeric(0),
            WireIdentifier::Numeric(0),
            partitioning,
        );
        let mut batch = [0; BATCH_HEADER_SIZE];
        batch[BATCH_PRODUCER_OFFSET] = 1;
        body.extend_from_slice(&batch);
        cases.push((
            Operation::SendMessages,
            body,
            IggyError::ProducerPartitionRequired,
        ));
    }
    cases.push((
        Operation::DeleteSegments,
        DeleteSegmentsRequest {
            stream_id: WireIdentifier::Numeric(0),
            topic_id: WireIdentifier::Numeric(0),
            partition_id: 99,
            segments_count: 1,
        }
        .to_bytes()
        .to_vec(),
        missing_partition(),
    ));
    for (index, (operation, body, expected)) in cases.into_iter().enumerate() {
        let request = request_message(operation, 1, 1, index as u64 + 1, &body);
        dispatch_partition_request(
            &shard,
            request,
            PartitionRequester {
                vsr_client_id: 1,
                bound_session: 1,
                origin: ClientOrigin::capture(&shard.bus, 91),
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            None,
            None,
            None,
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            index + 1,
            "{operation:?} must reply exactly once"
        );
        let (_, frame) = replies.last().unwrap();
        let start = std::mem::offset_of!(ReplyHeader, status);
        let status = u32::from_le_bytes(frame[start..start + 4].try_into().unwrap());
        assert_eq!(status, expected.as_code(), "{operation:?}");
    }
}

/// A link's store of its position ends with the revision of its shadow
/// partition, which the origin orders the store by. The rewrite of the
/// group name to its id must keep it.
#[compio::test]
async fn given_a_link_store_that_names_its_revision_when_rewriting_the_group_should_keep_the_revision()
 {
    const REVISION: u64 = 1_766_900_000_000_000;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = create_one_partition(&shard);
    create_consumer_group(&shard);
    let write = request_message(
        Operation::StoreConsumerOffset,
        1,
        1,
        2,
        &StoreLinkOffsetRequest {
            store: StoreConsumerOffsetRequest {
                consumer: WireConsumer::external_group(WireIdentifier::named("group").unwrap()),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                offset: 1,
                ack: iggy_binary_protocol::AckLevel::Quorum,
            },
            created_revision: REVISION,
        }
        .to_bytes(),
    );

    let write = maybe_rewrite_consumer_offset_request(&shard, write, namespace).unwrap();

    let (request, consumed) = StoreLinkOffsetRequest::decode(write.body()).unwrap();
    assert_eq!(consumed, write.body().len());
    assert_eq!(
        request.store.consumer,
        WireConsumer::external_group(WireIdentifier::numeric(0))
    );
    assert_eq!(request.created_revision, REVISION);
}
