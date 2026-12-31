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

#[compio::test]
async fn given_a_primary_with_a_deferred_view_change_when_reading_should_refuse_old_history() {
    let (mut fixture, _) = Box::pin(BoundPoll::activated()).await;
    let partition = fixture.partition.as_mut().unwrap();
    let message = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
            header.view = 1;
            header.replica = 1;
        });
    partition.defer_view_transition(server_common::MessageBag::StartViewChange(message));
    assert!(partition.consensus().is_primary());
    assert!(partition.consensus().is_normal());
    assert!(matches!(
        fixture.poll().await,
        PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
    ));
    assert_eq!(fixture.group_offsets(), (None, None));
    let (owner, ..) = fixture.served.as_ref().unwrap();
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .poll_metadata(fixture.namespace, None, BOUND_CLIENT)
        .unwrap();
    let (reply, replies) = channel(1);
    owner
        .on_partition_read(
            fixture.namespace,
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: None,
                metadata,
            },
            reply,
            None,
        )
        .await;
    assert!(matches!(
        replies.try_recv().unwrap(),
        PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
    ));
}

#[compio::test]
async fn given_a_primary_with_a_batch_it_did_not_commit_when_asked_should_report_it_until_the_commit()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut partition, config) = partition_with_messages(&bus, namespace, &["committed"]).await;
    let (op, _reply) = prepare_messages(&mut partition, namespace, &["pending"], (2, 0)).await;
    let created_revision = partition.created_revision();
    let metadata = PollTestMetadata::new((Users::default(), (StreamsInner::default().into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), created_revision),
    );
    owner.plane.partitions().insert(namespace, partition);
    let ask = |namespace| {
        let owner = &owner;
        async move {
            let (reply, replies) = channel(1);
            owner
                .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
                .await;
            replies.try_recv().expect("the owner answers at once")
        }
    };

    let pending = ask(namespace).await;
    assert!(
        matches!(
            pending,
            PartitionReadReply::Uncommitted { pending: true, created_revision: revision }
                if revision == created_revision
        ),
        "the batch waits in the pipeline, got {pending:?}"
    );
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition.consensus().advance_commit_max(op);
    partition.commit_journal(&config).await;
    let settled = ask(namespace).await;
    assert!(
        matches!(
            settled,
            PartitionReadReply::Uncommitted { pending: false, .. }
        ),
        "the batch committed, got {settled:?}"
    );
    let absent = ask(IggyNamespace::new(0, 0, 1)).await;
    assert!(
        matches!(absent, PartitionReadReply::NotFound),
        "no copy of the partition here, got {absent:?}"
    );
}

#[compio::test]
async fn given_a_primary_with_commits_it_did_not_apply_outside_its_pipeline_when_asked_should_report_them_until_applied()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut partition, config) = partition_with_messages(&bus, namespace, &["committed"]).await;
    let (op, _reply) = prepare_messages(&mut partition, namespace, &["recovered"], (2, 0)).await;
    // A primary that took over rebuilds its pipeline past the commit of its
    // group, and the batch that committed below waits in its journal alone.
    partition
        .consensus()
        .with_pipeline_mut(LocalPipeline::pop_message);
    partition.consensus().advance_commit_max(op);
    let created_revision = partition.created_revision();
    let metadata = PollTestMetadata::new((Users::default(), (StreamsInner::default().into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), created_revision),
    );
    owner.plane.partitions().insert(namespace, partition);
    let ask = || {
        let owner = &owner;
        async move {
            let (reply, replies) = channel(1);
            owner
                .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
                .await;
            replies.try_recv().expect("the owner answers at once")
        }
    };

    let pending = ask().await;
    assert!(
        matches!(
            pending,
            PartitionReadReply::Uncommitted { pending: true, created_revision: revision }
                if revision == created_revision
        ),
        "the committed batch is not applied yet, got {pending:?}"
    );
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition.commit_journal(&config).await;
    assert_eq!(partition.consensus().commit_min(), op);
    let applied = ask().await;
    assert!(
        matches!(
            applied,
            PartitionReadReply::Uncommitted { pending: false, .. }
        ),
        "the committed batch is applied, got {applied:?}"
    );
}

#[compio::test]
async fn given_a_primary_with_a_prepare_that_appends_no_message_when_asked_should_report_no_uncommitted_batch()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut partition, config) = partition_with_messages(&bus, namespace, &["committed"]).await;
    let created_revision = partition.created_revision();
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: created_revision,
        group_id: 3,
        owner: ConsumerGroupOwner {
            client_id: 1,
            session: 1,
            generation: 1,
        },
        metadata_op: 1,
    };
    prepare_group_owner(&mut partition, installation).await;
    assert!(!partition.consensus().pipeline_is_empty());
    let metadata = PollTestMetadata::new((Users::default(), (StreamsInner::default().into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, config, namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), created_revision),
    );
    owner.plane.partitions().insert(namespace, partition);

    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
        .await;

    let answer = replies.try_recv().expect("the owner answers at once");
    assert!(
        matches!(
            answer,
            PartitionReadReply::Uncommitted { pending: false, .. }
        ),
        "the prepare installs a group owner and appends no message, got {answer:?}"
    );
}

#[compio::test]
async fn given_a_backup_or_view_changing_replica_when_asked_for_uncommitted_should_report_pending()
{
    const CREATED_REVISION: u64 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let config = partitions_config();
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        namespace.inner(),
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut backup = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        config.segment_size,
    );
    backup.set_created_revision(CREATED_REVISION);
    let metadata = PollTestMetadata::new((Users::default(), (StreamsInner::default().into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), CREATED_REVISION),
    );
    owner.plane.partitions().insert(namespace, backup);

    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
        .await;
    assert!(
        matches!(
            replies.try_recv().unwrap(),
            PartitionReadReply::Uncommitted {
                pending: true,
                created_revision: CREATED_REVISION
            }
        ),
        "a backup must answer pending so a view change before fetch cannot mistake it for settled"
    );

    // An acting primary with a deferred view transition must also report pending.
    let (mut primary, _) = partition_with_messages(&bus, namespace, &["committed"]).await;
    let revision = primary.created_revision();
    let message = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
            header.view = 1;
            header.replica = 1;
        });
    primary.defer_view_transition(server_common::MessageBag::StartViewChange(message));
    owner.plane.partitions().remove(&namespace);
    owner.plane.partitions().insert(namespace, primary);
    owner
        .shards_table
        .insert(namespace, PartitionLocation::new(ShardId::new(0), revision));

    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
        .await;
    assert!(
        matches!(
            replies.try_recv().unwrap(),
            PartitionReadReply::Uncommitted {
                pending: true,
                created_revision
            } if created_revision == revision
        ),
        "a primary with a deferred view transition must report pending"
    );
}

#[compio::test]
async fn given_a_primary_when_asked_where_its_log_ends_should_name_the_offset_after_its_last_commit()
 {
    let (mut fixture, _) = Box::pin(BoundPoll::activated()).await;
    let _: PartitionReadReply = fixture.poll().await;
    let (owner, ..) = fixture.served.as_ref().unwrap();
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(fixture.namespace, None, 0)
        .unwrap();
    let (reply, replies) = channel(1);

    owner
        .on_partition_read(
            fixture.namespace,
            PartitionRead::EndOnPrimary { metadata },
            reply,
            None,
        )
        .await;

    let reply = replies.try_recv().unwrap();
    assert!(
        matches!(reply, PartitionReadReply::End { end: 1 }),
        "the partition committed offset 0, got {reply:?}"
    );
}

#[compio::test]
async fn given_deleted_history_when_retirement_read_names_old_incarnation_should_refuse_replacement()
 {
    const ORIGINAL_REVISION: u64 = 7;
    const REPLACEMENT_REVISION: u64 = 8;
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let config = partitions_config();
    let metadata = PollTestMetadata::new((Users::default(), (StreamsInner::default().into(), ())));
    let (owner, _sender) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
    let identity = SessionIdentity {
        client_id: 1,
        session: 1,
        metadata_watermark: 100,
    };
    for revision in [ORIGINAL_REVISION, REPLACEMENT_REVISION] {
        let (mut partition, _) =
            partition_with_messages_at_revision(&bus, namespace, &["message"], revision).await;
        delete_history(&mut partition, &config, 10).await;
        owner.plane.partitions().remove(&namespace);
        owner.plane.partitions().insert(namespace, partition);
        let (reply, replies) = channel(1);
        owner
            .on_partition_read(
                namespace,
                PartitionRead::SessionsRetired {
                    ended: Arc::from([identity]),
                    retired_through: identity.metadata_watermark,
                    created_revision: ORIGINAL_REVISION,
                },
                reply,
                None,
            )
            .await;
        let reply = replies.try_recv().unwrap();
        if revision == ORIGINAL_REVISION {
            assert!(matches!(
                reply,
                PartitionReadReply::SessionsRetired(partitions::BatchRetirement::Retired)
            ));
        } else {
            assert!(matches!(reply, PartitionReadReply::NotFound));
        }
    }
}

#[compio::test]
async fn given_pending_attached_poll_when_metadata_changes_should_fence_only_affected_reads() {
    const CLIENT: u128 = 41;
    const OTHER_CLIENT: u128 = 42;
    const USER: u32 = 7;
    const GROUP: u64 = 7;
    #[derive(Debug, Clone, Copy)]
    enum Change {
        Logout,
        Leave,
        OtherLeave,
        MissingLeave,
        Rejoin,
        Delete,
        RevokePermissions,
        Rotation,
    }
    for (change, unbound) in [
        Change::Logout,
        Change::Leave,
        Change::OtherLeave,
        Change::MissingLeave,
        Change::Rejoin,
        Change::Delete,
        Change::RevokePermissions,
        Change::Rotation,
    ]
    .into_iter()
    .flat_map(|change| [(change, false), (change, true)])
    {
        let namespace = IggyNamespace::new(0, 0, 0);
        let bus = Rc::new(IggyMessageBus::new(0));
        let (mut partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
        let mut inner = StreamsInner::default();
        let mut stream = Stream::default();
        let mut topic = Topic::default();
        topic.partitions.push(Partition::new(
            0,
            namespace.inner(),
            IggyTimestamp::default(),
            1,
            0,
        ));
        for (group_id, client_id) in [(GROUP, CLIENT), (GROUP + 1, OTHER_CLIENT)] {
            let mut group = ConsumerGroup::new(group_id, Arc::from(format!("group-{group_id}")));
            let mut member = ConsumerGroupMember::new(0, client_id);
            member.session = Some(1);
            group.members.insert(member);
            group.rebalance_members(&topic.partitions, group_id, 1);
            let assignment = &group.assignments[&0];
            let pending = assignment.pending.unwrap();
            let installation = InstallConsumerGroupOwnerRequest {
                incarnation: assignment.incarnation,
                group_id,
                owner: pending.owner,
                metadata_op: pending.metadata_op,
            };
            let op = install_group_owner(&mut partition, &config, installation).await;
            assert!(group.complete_revocation(0, &installation, op));
            topic.consumer_groups.insert(group_id, Box::new(group));
        }
        stream.topics.insert(topic);
        inner.items.insert(Arc::new(stream), WITHOUT_OP);
        inner.recompute_consumer_group_metadata();
        let metadata = PollTestMetadata::new((Users::default(), (inner.into(), ())));
        let (owner, _owner_sender) = owner_with_metadata(&bus, config, namespace, metadata);
        owner
            .shards_table
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 1));
        let partitions = owner.plane.partitions();
        partitions.insert(namespace, partition);
        let mut table = ClientTable::new(1);
        let header = PrepareHeader {
            client: CLIENT,
            user_id: USER,
            operation: Operation::Register,
            op: 1,
            ..Default::default()
        };
        table
            .commit_register(
                CLIENT,
                USER,
                [0x5a; 32],
                build_reply_message_with(&header, 0, |_| {}),
            )
            .unwrap();
        let (_stop, stop) = channel(1);
        let pump = owner.run_message_pump(stop, Arc::new(AtomicBool::new(false)));
        futures::pin_mut!(pump);

        let session = table.attach_session(CLIENT, header.op, USER).unwrap();
        let streams = owner.plane.metadata().mux_stm.streams();
        let mut completions = Vec::new();
        for group in [None, Some(GROUP)]
            .into_iter()
            .filter(|group| !unbound || group.is_none())
        {
            let attachment = ConsumerAttachment {
                session: session.clone(),
                metadata: streams.poll_metadata(namespace, group, CLIENT).unwrap(),
            };
            let attachment = if unbound {
                super::super::PollAttachment::Unbound {
                    user_id: USER,
                    credential: CredentialProof::account(0, FIXTURE_OP),
                    metadata: attachment.metadata,
                }
            } else {
                super::super::PollAttachment::Bound(attachment)
            };
            let (reply, replies) = channel(1);
            let completion = owner
                .poll_completions
                .try_reserve(namespace, reply, Some(attachment))
                .expect("reserve the attached read");
            let plan = partitions
                .build_poll_snapshot(
                    &namespace,
                    group.map_or(PollingConsumer::Consumer(USER as usize, 0), |group| {
                        PollingConsumer::ConsumerGroup(usize::try_from(group).unwrap(), 0)
                    }),
                    &PollingArgs::new(PollingStrategy::first(), 1, true),
                )
                .expect("the group has an unread message");
            let result = plan.execute_resident();
            completions.push((group, completion, replies, result));
        }
        match change {
            Change::Logout => {
                table.end_session(CLIENT, USER, table.get_epoch(CLIENT).unwrap(), 100);
            }
            Change::Leave => {
                streams.remove_consumer_group_member(CLIENT, IggyTimestamp::default(), 0, None);
            }
            Change::OtherLeave => {
                streams.remove_consumer_group_member(
                    OTHER_CLIENT,
                    IggyTimestamp::default(),
                    0,
                    None,
                );
            }
            Change::MissingLeave => {
                streams.remove_consumer_group_member(
                    OTHER_CLIENT + 1,
                    IggyTimestamp::default(),
                    0,
                    None,
                );
            }
            Change::Rejoin => apply_poll_metadata(
                &owner,
                Operation::JoinConsumerGroup,
                JoinConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    group_id: WireIdentifier::numeric(u32::try_from(GROUP).unwrap()),
                    client_id: CLIENT,

                    session: 1,
                }
                .to_bytes(),
            ),
            Change::Delete => apply_poll_metadata(
                &owner,
                Operation::DeleteTopic,
                DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                }
                .to_bytes(),
            ),
            Change::RevokePermissions => apply_poll_metadata(
                &owner,
                Operation::UpdatePermissions,
                UpdatePermissionsRequest {
                    user_id: WireIdentifier::numeric(USER),
                    permissions: None,
                }
                .to_bytes(),
            ),
            Change::Rotation => {
                apply_poll_metadata_at(
                    &owner,
                    FIXTURE_OP + 1,
                    Operation::ChangePassword,
                    ChangePasswordRequest {
                        user_id: WireIdentifier::numeric(USER),
                        access_revision: FIXTURE_OP,
                        keep_session: true,
                        password_hash: "new-hash".to_owned(),
                    }
                    .to_bytes(),
                );
                // The commit path ends the sessions of the account with it.
                table.end_user_sessions(USER, FIXTURE_OP + 1);
            }
        }
        for (group, completion, replies, result) in completions {
            let stale = matches!(
                change,
                Change::Delete | Change::RevokePermissions | Change::Rotation
            ) || (matches!(change, Change::Logout) && !unbound)
                || (matches!(change, Change::Leave) && group.is_some());
            completion.complete(result).await;
            assert!(futures::poll!(pump.as_mut()).is_pending());
            let reply = replies
                .try_recv()
                .expect("the owner must validate the completion");
            if stale {
                let expected = match change {
                    Change::RevokePermissions => IggyError::Unauthorized,
                    Change::Rotation if unbound => IggyError::Unauthenticated,
                    Change::Logout
                    | Change::Leave
                    | Change::OtherLeave
                    | Change::MissingLeave
                    | Change::Rejoin
                    | Change::Delete
                    | Change::Rotation => IggyError::TransientNotAccepted,
                };
                assert!(
                    matches!(
                        reply,
                        PartitionReadReply::Rejected(ref error) if *error == expected
                    ),
                    "{change:?}, group {group:?}: stale authorization must reject, got {reply:?}"
                );
            } else {
                assert!(
                    matches!(
                        reply,
                        PartitionReadReply::Poll {
                            current_offset: 0,
                            ..
                        }
                    ),
                    "fresh authorization must accept, got {reply:?}"
                );
            }
            if group.is_some() {
                let expected = if stale {
                    (None, None)
                } else {
                    (Some(0), Some(0))
                };
                assert_eq!(
                    partitions.group_offset_state(&namespace, GROUP).unwrap(),
                    expected,
                    "{change:?}: completion must preserve group progress"
                );
            } else {
                let (stored, _) = partitions
                    .consumer_offset_read(&namespace, PollingConsumer::Consumer(USER as usize, 0))
                    .unwrap();
                assert_eq!(
                    stored,
                    (!stale).then_some(0),
                    "{change:?}: completion must preserve consumer progress"
                );
            }
        }
    }
}

// Wider than u64, so a refusal that truncated it would name another client.
const BOUND_CLIENT: u128 = (1 << 64) + 41;

const BOUND_GROUP: u64 = 7;

/// Another node's rebalance moved the partition to a newer owner, and this
/// node's metadata has not applied it. The stale owner's auto-commit would
/// otherwise be stamped with the new owner's generation.
#[compio::test]
async fn given_newer_installed_owner_when_stale_owner_polls_on_primary_should_refuse_without_progress()
 {
    let (mut fixture, activated) = Box::pin(BoundPoll::activated()).await;
    fixture
        .install(InstallConsumerGroupOwnerRequest {
            owner: ConsumerGroupOwner {
                client_id: OTHER_CLIENT,
                session: 1,
                generation: activated.owner.generation + 1,
            },
            metadata_op: activated.metadata_op + 1,
            ..activated
        })
        .await;

    let reply = fixture.poll().await;
    fixture.commit().await;
    assert_eq!(
        fixture.group_offsets(),
        (None, None),
        "the stale owner's read must not move the new owner's progress"
    );
    assert_not_owned(&reply);
}

/// The last member left, so the partition installed an unassigned owner. An
/// automatic commit under it fails at apply on every replica.
#[compio::test]
async fn given_unassigned_installed_owner_when_stale_owner_polls_on_primary_should_refuse_without_fatal_commit()
 {
    let (mut fixture, activated) = Box::pin(BoundPoll::activated()).await;
    fixture
        .install(InstallConsumerGroupOwnerRequest {
            owner: ConsumerGroupOwner {
                client_id: 0,
                session: 0,
                generation: activated.owner.generation + 1,
            },
            metadata_op: activated.metadata_op + 1,
            ..activated
        })
        .await;

    let reply = fixture.poll().await;
    fixture.commit().await;
    assert_eq!(fixture.group_offsets(), (None, None));
    assert_not_owned(&reply);
}

/// Metadata activates an owner only after its install committed, but this
/// replica can apply the install later. The owner retries until it does.
#[compio::test]
async fn given_unapplied_install_when_new_owner_polls_on_primary_should_retry_until_it_applies() {
    let (mut fixture, _) = Box::pin(BoundPoll::activated()).await;
    let successor = fixture.reconnect_owner();

    let reply = fixture.poll().await;
    assert!(
        matches!(
            reply,
            PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
        ),
        "the partition has not applied generation {}, got {reply:?}",
        successor.owner.generation
    );
    assert_eq!(fixture.group_offsets(), (None, None));

    fixture.install(successor).await;
    let reply = fixture.poll().await;
    fixture.commit().await;
    assert_served(&reply, successor.owner.generation);
    assert_eq!(fixture.group_offsets(), (Some(0), Some(0)));
}

#[compio::test]
async fn given_installed_owner_when_it_polls_on_primary_should_serve_its_generation() {
    let (mut fixture, activated) = Box::pin(BoundPoll::activated()).await;

    let reply = fixture.poll().await;
    fixture.commit().await;
    assert_served(&reply, activated.owner.generation);
    assert_eq!(fixture.group_offsets(), (Some(0), Some(0)));
}

#[compio::test]
async fn given_a_captured_offset_read_when_partition_is_replaced_should_not_read_new_history() {
    const REPLACEMENT_REVISION: u64 = 2;
    let (mut fixture, _) = Box::pin(BoundPoll::activated()).await;
    fixture.poll().await;
    fixture.commit().await;
    let (owner, ..) = fixture.served.as_ref().unwrap();
    let namespace = fixture.namespace;
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(namespace, None, BOUND_CLIENT)
        .unwrap();

    for replaced in [false, true] {
        if replaced {
            let (replacement, _) = partition_with_messages_at_revision(
                &fixture.bus,
                namespace,
                &["new history"],
                REPLACEMENT_REVISION,
            )
            .await;
            owner.plane.partitions().remove(&namespace).unwrap();
            owner.plane.partitions().insert(namespace, replacement);
            owner.shards_table.insert(
                namespace,
                PartitionLocation::new(ShardId::new(0), REPLACEMENT_REVISION),
            );
        }
        for read in [
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: Some(PollingConsumer::ConsumerGroup(
                    usize::try_from(BOUND_GROUP).unwrap(),
                    0,
                )),
                metadata,
            },
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: None,
                metadata,
            },
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Group(u32::try_from(BOUND_GROUP).unwrap()),
                metadata,
            },
        ] {
            let has_offset = matches!(
                &read,
                PartitionRead::ConsumerOffsetOnPrimary {
                    consumer: Some(_),
                    ..
                }
            );
            let (reply, replies) = channel(1);
            owner.on_partition_read(namespace, read, reply, None).await;
            let reply = replies.try_recv().unwrap();
            if replaced {
                assert!(
                    matches!(
                        reply,
                        PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
                    ),
                    "captured read must not read the replacement, got {reply:?}"
                );
            } else {
                let PartitionReadReply::ConsumerOffset { stored, .. } = reply else {
                    panic!("the original history should answer the read, got {reply:?}");
                };
                assert_eq!(stored, has_offset.then_some(0));
            }
        }
    }
}

/// Equal generations alone must not bind the poller: the partition's owner
/// at that generation is another client.
#[compio::test]
async fn given_other_client_installed_at_same_generation_when_owner_polls_on_primary_should_refuse()
{
    let (mut fixture, activated) = BoundPoll::activated_without_install().await;
    fixture
        .install(InstallConsumerGroupOwnerRequest {
            owner: ConsumerGroupOwner {
                client_id: OTHER_CLIENT,
                ..activated.owner
            },
            ..activated
        })
        .await;

    let reply = fixture.poll().await;
    fixture.commit().await;
    assert_eq!(fixture.group_offsets(), (None, None));
    assert_not_owned(&reply);
}

/// A normal backup names the primary of its view, so the poller or offset
/// writer goes there at once. A backup in transfer cannot vouch for the view
/// and stays transient.
#[compio::test]
async fn given_backup_when_polled_on_primary_should_name_the_primary_unless_transferring() {
    const BACKUP_REPLICA: u8 = 1;
    const REPLICA_COUNT: u8 = 3;
    const CREATED_REVISION: u64 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let config = partitions_config();
    let consensus = VsrConsensus::new(
        1,
        BACKUP_REPLICA,
        REPLICA_COUNT,
        namespace.inner(),
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        config.segment_size,
    );
    partition.set_created_revision(CREATED_REVISION);
    let mut topic = Topic::default();
    topic.partitions.push(Partition::new(
        0,
        namespace.inner(),
        IggyTimestamp::default(),
        CREATED_REVISION,
        0,
    ));
    let mut stream = Stream::default();
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    let metadata = PollTestMetadata::new((Users::default(), (inner.into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, config, namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), CREATED_REVISION),
    );
    owner.plane.partitions().insert(namespace, partition);
    let mut table = ClientTable::new(1);
    let registration = PrepareHeader {
        client: BOUND_CLIENT,
        user_id: BOUND_USER,
        operation: Operation::Register,
        op: 1,
        ..Default::default()
    };
    table
        .commit_register(
            BOUND_CLIENT,
            BOUND_USER,
            [0x5a; 32],
            build_reply_message_with(&registration, 0, |_| {}),
        )
        .unwrap();

    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, PartitionRead::Primary, reply, None)
        .await;
    let reply = replies.try_recv().expect("the owner answers the read");
    assert!(
        matches!(
            reply,
            PartitionReadReply::Primary {
                configuration_epoch: 0,
                view: 0,
                primary: 0
            }
        ),
        "the backup must name the primary of view 0, got {reply:?}"
    );

    for (transferring, expected) in [
        (false, IggyError::NotPrimary),
        (true, IggyError::TransientNotAccepted),
    ] {
        if transferring {
            owner
                .plane
                .partitions()
                .with_partition(&namespace, |partition| {
                    partition.consensus().begin_state_transfer_await();
                })
                .unwrap();
        }
        let attachment = ConsumerAttachment {
            session: table.attach_session(BOUND_CLIENT, 1, BOUND_USER).unwrap(),
            metadata: owner
                .plane
                .metadata()
                .mux_stm
                .streams()
                .poll_metadata(namespace, None, BOUND_CLIENT)
                .expect("metadata names the partition"),
        };
        let metadata = attachment.metadata;
        for read in [
            PartitionRead::PollOnPrimary {
                consumer: PollingConsumer::Consumer(1, 0),
                args: PollingArgs::new(PollingStrategy::first(), 1, true),
                attachment,
            },
            PartitionRead::UnboundPollOnPrimary {
                consumer: PollingConsumer::Consumer(1, 0),
                args: PollingArgs::new(PollingStrategy::next(), 1, false),
                user_id: BOUND_USER,
                credential: CredentialProof::account(1, 1),
                metadata,
            },
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: Some(PollingConsumer::Consumer(1, 0)),
                metadata,
            },
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: None,
                metadata,
            },
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Group(1),
                metadata,
            },
        ] {
            let (reply, replies) = channel(1);
            owner.on_partition_read(namespace, read, reply, None).await;
            let reply = replies.try_recv().expect("the owner answers the read");
            assert!(
                matches!(&reply, PartitionReadReply::Rejected(error) if *error == expected),
                "transferring {transferring}: expected {expected:?}, got {reply:?}"
            );
        }

        let attachment = ConsumerAttachment {
            session: table.attach_session(BOUND_CLIENT, 1, BOUND_USER).unwrap(),
            metadata: owner
                .plane
                .metadata()
                .mux_stm
                .streams()
                .consumer_offset_metadata(namespace, None, BOUND_CLIENT)
                .expect("metadata names the partition"),
        };
        assert_eq!(
            owner.validate_partition_attachment(&consumer_offset_store(namespace), &attachment),
            Err(expected),
            "transferring {transferring}: an attached offset write"
        );
    }
}

/// The owner allows a poll, and its partition can start to replace its history
/// while the poll reads outside the pump.
#[compio::test]
async fn given_a_detached_poll_when_its_history_changes_before_completion_should_refuse_it() {
    const CREATED_REVISION: u64 = 1;
    for history_changes in [false, true] {
        let namespace = IggyNamespace::new(0, 0, 0);
        let bus = Rc::new(IggyMessageBus::new(0));
        let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
        let mut topic = Topic::default();
        topic.partitions.push(Partition::new(
            0,
            namespace.inner(),
            IggyTimestamp::default(),
            CREATED_REVISION,
            0,
        ));
        let mut stream = Stream::default();
        stream.topics.insert(topic);
        let mut inner = StreamsInner::default();
        inner.items.insert(Arc::new(stream), WITHOUT_OP);
        let users = Users::default();
        users.ensure_root_user("iggy", "password-hash");
        let metadata = PollTestMetadata::new((users, (inner.into(), ())));
        let (owner, _inbox) = owner_with_metadata(&bus, config, namespace, metadata);
        owner.shards_table.insert(
            namespace,
            PartitionLocation::new(ShardId::new(0), CREATED_REVISION),
        );
        let partitions = owner.plane.partitions();
        partitions.insert(namespace, partition);
        let attachment = super::super::PollAttachment::Unbound {
            user_id: DEFAULT_ROOT_USER_ID,
            credential: CredentialProof::account(
                ROOT_USER_CREATED_AT_MICROS,
                ROOT_USER_ACCESS_REVISION,
            ),
            metadata: owner
                .plane
                .metadata()
                .mux_stm
                .streams()
                .poll_metadata(namespace, None, BOUND_CLIENT)
                .expect("metadata names the partition"),
        };
        let (reply, replies) = channel(1);
        let result = partitions
            .build_poll_snapshot(
                &namespace,
                PollingConsumer::Consumer(1, 0),
                &PollingArgs::new(PollingStrategy::first(), 1, false),
            )
            .expect("the partition holds a message")
            .execute_resident();
        owner
            .poll_completions
            .try_reserve(namespace, reply, Some(attachment))
            .expect("reserve the attached read")
            .complete(result)
            .await;
        let completion = owner
            .poll_completions
            .try_recv()
            .expect("the read reached its owner");

        if history_changes {
            let partition = partitions
                .get_mut_by_ns(&namespace)
                .expect("partition exists");
            partition.begin_quarantine(partition.offset_frontier());
            assert!(partition.read_history_is_changing());
        }
        owner.on_poll_completed(*completion).await;

        let reply = replies.try_recv().expect("the owner answers the poll");
        let refused = matches!(
            reply,
            PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
        );
        let served =
            matches!(&reply, PartitionReadReply::Poll { fragments, .. } if !fragments.is_empty());
        assert_eq!(
            (served, refused),
            (!history_changes, history_changes),
            "{reply:?}"
        );
    }
}

#[compio::test]
async fn given_a_pending_view_write_when_read_on_primary_should_serve_only_after_it_lands() {
    const CREATED_REVISION: u64 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let mut topic = Topic::default();
    topic.partitions.push(Partition::new(
        0,
        namespace.inner(),
        IggyTimestamp::default(),
        CREATED_REVISION,
        0,
    ));
    let mut stream = Stream::default();
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    let users = Users::default();
    users.ensure_root_user("iggy", "password-hash");
    let metadata = PollTestMetadata::new((users, (inner.into(), ())));
    let (owner, _inbox) = owner_with_metadata(&bus, partitions_config(), namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), CREATED_REVISION),
    );
    owner.plane.partitions().insert(
        namespace,
        primary_with_pending_view_write(Rc::clone(&bus), namespace, CREATED_REVISION),
    );
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .poll_metadata(namespace, None, BOUND_CLIENT)
        .expect("metadata names the partition");
    let consumer = PollingConsumer::Consumer(1, 0);
    let primary_reads = || {
        [
            PartitionRead::UnboundPollOnPrimary {
                consumer,
                args: PollingArgs::new(PollingStrategy::first(), 1, false),
                user_id: DEFAULT_ROOT_USER_ID,
                credential: CredentialProof::account(
                    ROOT_USER_CREATED_AT_MICROS,
                    ROOT_USER_ACCESS_REVISION,
                ),
                metadata,
            },
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: Some(consumer),
                metadata,
            },
            PartitionRead::ConsumerOffsetOnPrimary {
                consumer: None,
                metadata,
            },
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Group(1),
                metadata,
            },
            PartitionRead::ResolveSegmentDeleteOffset { count: 1 },
        ]
    };

    // The view write is pending: a read of messages or offsets waits for it,
    // and no other read that needs the primary is served.
    let mut held = Vec::new();
    for read in primary_reads() {
        let waits = read.reads_messages_or_offset();
        let (reply, replies) = channel(1);
        owner.on_partition_read(namespace, read, reply, None).await;
        if waits {
            assert!(
                replies.try_recv().is_err(),
                "a pending view write holds the read"
            );
            held.push(replies);
        } else {
            let reply = replies.try_recv().expect("the owner answers the read");
            assert!(
                matches!(
                    reply,
                    PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
                ),
                "a pending view write refuses the read, got {reply:?}"
            );
        }
    }
    assert_eq!(owner.held_read_count(), held.len());
    for landed in [false, true] {
        if landed {
            let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
            assert!(partition.persist_superblock_if_needed().await);
            grant_quorum_lease(partition.consensus());
            // The tick finds the primary started. It serves nothing itself:
            // a held read runs again through the inbox, or is refused when
            // the inbox is full.
            owner.expire_held_reads();
            assert_eq!(owner.held_read_count(), 0);
            for replies in &held {
                assert!(matches!(
                    replies.try_recv(),
                    Err(_)
                        | Ok(PartitionReadReply::Rejected(
                            IggyError::TransientNotAccepted
                        ))
                ));
            }
            for read in primary_reads() {
                let (reply, replies) = channel(1);
                owner.on_partition_read(namespace, read, reply, None).await;
                let reply = replies.try_recv().expect("the owner answers the read");
                assert!(
                    !matches!(reply, PartitionReadReply::Rejected(_)),
                    "a persisted view serves the read, got {reply:?}"
                );
            }
        }
        let (reply, replies) = channel(1);
        owner
            .on_partition_read(
                namespace,
                PartitionRead::ConsumerOffset { consumer },
                reply,
                None,
            )
            .await;
        let reply = replies.try_recv().expect("the owner answers the read");
        assert!(
            !matches!(reply, PartitionReadReply::Rejected(_)),
            "landed {landed}: a read that needs no primary is served, got {reply:?}"
        );
    }
}

fn consumer_offset_store(namespace: IggyNamespace) -> Message<RoutedRequestHeader> {
    let body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        offset: 0,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(size);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
    request.transmute_header::<RoutedRequestHeader>(|_, header| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::StoreConsumerOffset,
            size: u32::try_from(size).unwrap(),
            group: namespace.inner(),
            client: BOUND_CLIENT,
            session: 1,
            request: 1,
            ..Default::default()
        }
    })
}

fn assert_not_owned(reply: &PartitionReadReply) {
    assert!(
        matches!(
            reply,
            PartitionReadReply::Rejected(IggyError::ConsumerGroupPartitionNotOwned(
                BOUND_CLIENT,
                0
            ))
        ),
        "the poller, client {BOUND_CLIENT}, is not the installed owner, got {reply:?}"
    );
}

fn assert_served(reply: &PartitionReadReply, generation: u64) {
    let PartitionReadReply::Poll {
        context,
        current_offset: 0,
        ..
    } = reply
    else {
        panic!("the installed owner must be served, got {reply:?}");
    };
    assert_eq!(context.owner_generation, generation);
}

/// Bound group polls of `BOUND_CLIENT`, driven through the owner's read gate
/// as a binary poll on the partition primary arrives. Metadata and the
/// partition apply owners independently, so either one can lag the other.
struct BoundPoll {
    namespace: IggyNamespace,
    bus: Rc<IggyMessageBus>,
    config: PartitionsConfig,
    group: ConsumerGroup,
    topic: Topic,
    partition: Option<Box<partitions::IggyPartition<Rc<IggyMessageBus>>>>,
    served: Option<(CompletionTestShard, TaggedSender, ClientTable)>,
}

impl BoundPoll {
    /// Metadata and the partition both name `BOUND_CLIENT`.
    async fn activated() -> (Self, InstallConsumerGroupOwnerRequest) {
        let (mut fixture, installation) = Self::pending().await;
        let op = fixture.install(installation).await;
        assert!(fixture.group.complete_revocation(0, &installation, op));
        (fixture, installation)
    }

    /// Metadata names `BOUND_CLIENT`, and the partition installed no owner.
    async fn activated_without_install() -> (Self, InstallConsumerGroupOwnerRequest) {
        let (mut fixture, installation) = Self::pending().await;
        assert!(fixture.group.complete_revocation(0, &installation, 2));
        (fixture, installation)
    }

    async fn pending() -> (Self, InstallConsumerGroupOwnerRequest) {
        let namespace = IggyNamespace::new(0, 0, 0);
        let bus = Rc::new(IggyMessageBus::new(0));
        let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
        let mut topic = Topic::default();
        topic.partitions.push(Partition::new(
            0,
            namespace.inner(),
            IggyTimestamp::default(),
            partition.created_revision(),
            0,
        ));
        let mut group = ConsumerGroup::new(BOUND_GROUP, Arc::from("bound-group"));
        let mut member = ConsumerGroupMember::new(0, BOUND_CLIENT);
        member.session = Some(1);
        group.members.insert(member);
        group.rebalance_members(&topic.partitions, 1, 1);
        let pending = group.assignments[&0].pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: group.assignments[&0].incarnation,
            group_id: BOUND_GROUP,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        let fixture = Self {
            namespace,
            bus,
            config,
            group,
            topic,
            partition: Some(Box::new(partition)),
            served: None,
        };
        (fixture, installation)
    }

    /// The owner reconnected with a new session. Metadata activates the new
    /// session's owner as if its install committed on another replica.
    fn reconnect_owner(&mut self) -> InstallConsumerGroupOwnerRequest {
        for (_, member) in &mut self.group.members {
            member.session = Some(2);
        }
        self.group.rebalance_members(&self.topic.partitions, 3, 2);
        let pending = self.group.assignments[&0].pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: self.group.assignments[&0].incarnation,
            group_id: BOUND_GROUP,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        assert!(self.group.complete_revocation(0, &installation, 99));
        installation
    }

    async fn install(&mut self, installation: InstallConsumerGroupOwnerRequest) -> u64 {
        let config = self.config.clone();
        if let Some(partition) = self.partition.as_mut() {
            return install_group_owner(partition, &config, installation).await;
        }
        let (owner, ..) = self.served.as_ref().unwrap();
        let partition = owner
            .plane
            .partitions()
            .get_mut_by_ns(&self.namespace)
            .unwrap();
        install_group_owner(partition, &config, installation).await
    }

    /// Freeze metadata on the first poll, then serve every poll from it.
    async fn poll(&mut self) -> PartitionReadReply {
        if let Some(partition) = self.partition.take() {
            let mut stream = Stream::default();
            let mut topic = self.topic.clone();
            topic
                .consumer_groups
                .insert(BOUND_GROUP, Box::new(self.group.clone()));
            stream.topics.insert(topic);
            let mut inner = StreamsInner::default();
            inner.items.insert(Arc::new(stream), WITHOUT_OP);
            let metadata = PollTestMetadata::new((Users::default(), (inner.into(), ())));
            let (owner, inbox) =
                owner_with_metadata(&self.bus, self.config.clone(), self.namespace, metadata);
            owner.shards_table.insert(
                self.namespace,
                PartitionLocation::new(ShardId::new(0), partition.created_revision()),
            );
            owner.plane.partitions().insert(self.namespace, *partition);
            let mut table = ClientTable::new(1);
            let registration = PrepareHeader {
                client: BOUND_CLIENT,
                user_id: BOUND_USER,
                operation: Operation::Register,
                op: 1,
                ..Default::default()
            };
            table
                .commit_register(
                    BOUND_CLIENT,
                    BOUND_USER,
                    [0x5a; 32],
                    build_reply_message_with(&registration, 0, |_| {}),
                )
                .unwrap();
            self.served = Some((owner, inbox, table));
        }
        let (owner, _, table) = self.served.as_mut().unwrap();
        let attachment = ConsumerAttachment {
            session: table.attach_session(BOUND_CLIENT, 1, BOUND_USER).unwrap(),
            metadata: owner
                .plane
                .metadata()
                .mux_stm
                .streams()
                .poll_metadata(self.namespace, Some(BOUND_GROUP), BOUND_CLIENT)
                .expect("metadata names the poller as the group's owner"),
        };
        let (reply, replies) = channel(1);
        owner
            .on_partition_read(
                self.namespace,
                PartitionRead::PollOnPrimary {
                    consumer: PollingConsumer::ConsumerGroup(
                        usize::try_from(BOUND_GROUP).unwrap(),
                        0,
                    ),
                    args: PollingArgs::new(PollingStrategy::first(), 1, true),
                    attachment,
                },
                reply,
                None,
            )
            .await;
        replies.try_recv().expect("the owner answers the read")
    }

    /// Commit what the poll prepared. A store that apply refuses would make
    /// every replica fatal, since each applies the same op to the same owner.
    async fn commit(&self) {
        let (owner, ..) = self.served.as_ref().unwrap();
        let partition = owner
            .plane
            .partitions()
            .get_mut_by_ns(&self.namespace)
            .unwrap();
        let op = partition.consensus().sequencer().current_sequence();
        partition.consensus().advance_commit_max(op);
        partition.commit_journal(&self.config).await;
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    }

    fn group_offsets(&self) -> (Option<u64>, Option<u64>) {
        let (owner, ..) = self.served.as_ref().unwrap();
        owner
            .plane
            .partitions()
            .group_offset_state(&self.namespace, BOUND_GROUP)
            .unwrap()
    }
}
