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

use super::admission::{FIRST_CLIENT, primary_with_clients};
use super::topic_options::update_resource_request;
use super::*;
use crate::stm::cluster::tests::{apply_at, client, partition_mut, resolved_request};
use crate::stm::stream::PlacementIndex;
use consensus::ReplicaSet;
use iggy_binary_protocol::primitives::cluster::WireReachability;
use iggy_binary_protocol::requests::cluster::{
    ReportClusterTransitionRequest, WireClusterAction, WireImportCatalog, WireImportStep,
    WireImportTopic,
};
use message_bus::{IggyMessageBus, MessageBusConfig};

pub(super) fn placement_request(
    client: u128,
    name: &str,
    count: u32,
) -> Message<RoutedRequestHeader> {
    create_topic_request_with_count(client, 0, WireIdentifier::numeric(0), name, count)
}

fn assigned_views(prepare: &Message<PrepareHeader>) -> Vec<u32> {
    PersistedCreateTopicRequest::decode_from(prepare.body())
        .unwrap()
        .partitions
        .into_iter()
        .map(|partition| partition.initial_view)
        .collect()
}

#[compio::test]
async fn given_a_create_topic_when_the_prepare_exceeds_the_frame_limit_should_refuse_before_placement()
 {
    let request = || placement_request(1, "events", 2);
    let required = placement_metadata()
        .prepare_request(request())
        .unwrap()
        .as_slice()
        .len();
    let with_limit = |max_message_size| {
        placement_metadata_with_bus(Rc::new(IggyMessageBus::with_tunables(
            0,
            MessageBusConfig {
                max_message_size,
                ..MessageBusConfig::default()
            },
        )))
    };
    let exact = with_limit(required);
    assert_eq!(
        exact.prepare_request(request()).unwrap().as_slice().len(),
        required
    );

    for limit in [required - 1, request().as_slice().len()] {
        let limited = with_limit(limit);
        let reply = limited
            .submit_request_in_process(request())
            .await
            .unwrap()
            .try_into_typed::<ReplyHeader>()
            .unwrap();
        assert_eq!(
            iggy_binary_protocol::result_code(reply.body()),
            Some(IggyError::TooBigMessagePayload.as_code()),
            "frame limit {limit}"
        );
        assert!(!reply.header().has_committed_result());
        assert_eq!(limited.allocator.highest(), 0);
        assert_eq!(limited.consensus.as_ref().unwrap().pipeline_len(), 0);
    }
}

#[test]
fn given_a_backup_that_appended_a_shadow_growth_when_it_admits_a_create_should_not_reuse_its_group_ids()
 {
    let backup = placement_metadata();
    let consensus = backup.consensus.as_ref().unwrap();
    let growth = ShadowTopicRequest::AddPartitions {
        target: ShadowTopicTarget {
            stream_id: 1,
            source: ShadowStream {
                origin: "dc-b".to_owned(),
                cluster_uid: 0x0b,
                stream_id: 7,
            },
            topic_id: 3,
            created_revision: 41,
        },
        partition_count: 3,
        create: Box::new(PersistedCreatePartitionsRequest {
            request: WireCreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(3),
                partitions_count: 1,
            },
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 7,
                initial_view: 0,
                members: Vec::new(),
            }],
        }),
    };
    let header = RoutedRequestHeader {
        client: message_bus::server_internal_client_id(server_common::sharding::METADATA_GROUP),
        group: server_common::sharding::METADATA_GROUP,
        ..RoutedRequestHeader::default()
    };
    let prepare = build_prepare_message(
        consensus,
        &header,
        Operation::ShadowTopic,
        &growth.to_bytes(),
    );

    backup.observe_prepare_runtime_state(&prepare);

    assert_eq!(backup.allocator.highest(), 7);
    let next = backup
        .prepare_request(placement_request(1, "next", 1))
        .unwrap();
    let assignments = PersistedCreateTopicRequest::decode_from(next.body())
        .unwrap()
        .partitions;
    assert_eq!(assignments[0].consensus_group_id, 8);
}

#[test]
fn given_a_configured_default_factor_when_admitting_a_create_without_one_should_place_that_many_members()
 {
    for (configured, expected) in [(None, 3), (Some(2), 2), (Some(5), 3)] {
        let metadata = placement_metadata();
        metadata.set_default_replication_factor(configured);
        assert_eq!(metadata.default_replication_factor(3), expected);
        let prepare = metadata
            .prepare_request(placement_request(1, "topic", 2))
            .unwrap();
        let request = PersistedCreateTopicRequest::decode_from(prepare.body()).unwrap();
        assert!(
            request
                .partitions
                .iter()
                .all(|partition| partition.members.len() == usize::from(expected)),
            "configured {configured:?}"
        );
    }
}

#[test]
fn given_a_promoted_node_when_placing_new_partitions_should_use_its_admission_rack() {
    let mut inner = movable();
    inner.cluster.admissions.get_mut(&10).unwrap().rack = Some("a".to_owned());
    let metadata = primary_with_clients(NoopBus, Users::default(), inner.clone(), 0, []);
    metadata.set_node_racks(&[
        Some("a".to_owned()),
        Some("b".to_owned()),
        Some("a".to_owned()),
    ]);
    metadata.set_default_replication_factor(Some(2));
    let prepare = metadata
        .prepare_request(placement_request(1, "other", 4))
        .unwrap();
    let request = PersistedCreateTopicRequest::decode_from(prepare.body()).unwrap();
    for partition in request.partitions {
        assert!(partition.members.contains(&1), "{:?}", partition.members);
    }
    let snapshot = metadata
        .placement_context(
            (0..4).map(|node| (node, WireReachability::Reachable, true)),
            0,
            Some(std::time::Instant::now()),
        )
        .unwrap();
    assert!(snapshot.is_current(&inner));
    inner.cluster.revision += 1;
    assert!(!snapshot.is_current(&inner));
    inner.cluster.revision -= 1;
    inner.revision += 1;
    assert!(!snapshot.is_current(&inner));
}

/// Nodes 0 and 1 share a rack, so each partition with two copies keeps one
/// in node 2, the only node of the other rack, to survive the loss of either.
#[test]
fn given_named_racks_when_admitting_a_create_should_put_a_copy_in_each_rack() {
    const PARTITIONS: u32 = 3;
    const LONE_RACK_NODE: u8 = 2;
    let metadata = placement_metadata();
    let rack = |name: &str| Some(name.to_owned());
    metadata.set_node_racks(&[rack("a"), rack("a"), rack("b")]);
    metadata.set_default_replication_factor(Some(2));

    let prepare = metadata
        .prepare_request(placement_request(1, "topic", PARTITIONS))
        .unwrap();

    let request = PersistedCreateTopicRequest::decode_from(prepare.body()).unwrap();
    assert_eq!(request.partitions.len(), PARTITIONS as usize);
    for partition in &request.partitions {
        assert_eq!(partition.members.len(), 2);
        assert!(
            partition.members.contains(&LONE_RACK_NODE),
            "members {:?}",
            partition.members
        );
    }
}

#[test]
fn given_a_live_receiver_without_capacity_when_planning_should_require_its_release() {
    let snapshot = placement_metadata()
        .placement_context(
            [
                (0, WireReachability::Reachable, true),
                (1, WireReachability::Reachable, false),
                (2, WireReachability::Unreachable, false),
                (3, WireReachability::Unknown, false),
            ],
            0b0110,
            Some(std::time::Instant::now()),
        )
        .unwrap();
    assert_eq!(snapshot.available, 0b0001);
    assert_eq!(snapshot.reachable, 0b0011);
    assert_eq!(snapshot.unreachable, 0b0100);
    assert_eq!(snapshot.sustained_unreachable, 0b0100);
}

#[test]
fn given_an_offline_replica_when_admitting_creates_should_spread_over_responsive_replicas() {
    let metadata = placement_metadata();
    metadata.observe_replica_readiness(&[false, true, true], 0, 0, None);
    let first = metadata
        .prepare_request(placement_request(1, "first", 4))
        .unwrap();
    assert_eq!(assigned_views(&first), [1, 2, 1, 2]);
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &first);
    let second = metadata
        .prepare_request(placement_request(2, "second", 2))
        .unwrap();
    assert_eq!(assigned_views(&second), [1, 2]);
    metadata.observe_replica_readiness(&[true; 3], 0, 0, None);
    let returned = metadata
        .prepare_request(placement_request(3, "returned", 2))
        .unwrap();
    assert_eq!(assigned_views(&returned), [0, 0]);
}

#[test]
fn given_a_partition_cap_when_importing_should_count_pending_topics_and_allow_retries() {
    let inner = stream_with_one_partition();
    let existing = inner.items[0].topics[0].created_at.as_micros();
    let users = Users::default();
    users.ensure_root_user("iggy", "password");
    let metadata = primary_with_clients(NoopBus, users, inner, 0, []);
    let import = |topic_id, name: &str, count| {
        let action = WireClusterAction::ImportCatalog(WireImportCatalog {
            operation_id: 1,
            generation: 1,
            step: WireImportStep::Topic(WireImportTopic {
                topic_id,
                created_at_us: existing,
                request: WireCreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    name: WireName::new(name).unwrap(),
                    partitions_count: count,
                    options: WireOptions::empty(),
                },
                deleted_up_to_offsets: vec![0; count as usize],
                derived_options: WireOptions::empty(),
                partitions: Vec::new(),
            }),
        });
        let body = resolved_request(1, 0, action).request.to_bytes();
        metadata.prepare_request(pat_request(1, 1, Operation::ManageCluster, &body))
    };
    metadata.set_partitions_max(1);
    assert!(matches!(
        import(1, "new", 1),
        Err(IggyError::PartitionsLimitReached)
    ));
    assert!(import(0, "existing", 1).is_ok());
    metadata.set_partitions_max(3);
    let first = import(1, "first", 2).unwrap();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    assert_eq!(metadata.pending_partitions().unwrap(), 2);
    assert!(matches!(
        import(2, "second", 1),
        Err(IggyError::TransientNotAccepted)
    ));
}

/// A retention start changes no member of the cluster, so a create admitted
/// while one waits in the pipeline is placed at once. The deletion floor
/// still waits for it, since the report can retract a start the floor reads.
#[test]
fn given_a_pending_retention_start_when_admitting_a_create_should_place_it() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    let report = ReportClusterTransitionRequest::RetentionStart {
        namespace: 1,
        incarnation: 1,
        configuration_epoch: 0,
        node: 1,
        start_offset: 20,
        metadata_op: 0,
    };

    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&report)
            .now_or_never(),
        None,
        "the report waits for its commit"
    );
    assert_eq!(consensus.pipeline_len(), 1);

    assert!(
        metadata
            .prepare_request(placement_request(1, "created", 1))
            .is_ok()
    );
    assert!(metadata.placement_change_pending());
}

/// A retention start changes no member of a partition, and the apply refuses
/// one that a committed move made stale, so a move admitted while one waits
/// goes ahead. A pending create still holds it back, and the deletion floor
/// still waits for the report.
#[test]
fn given_a_pending_retention_start_when_admitting_a_move_should_not_wait_for_it() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    consensus.restore_commit_state(1, 1);
    let report = ReportClusterTransitionRequest::RetentionStart {
        namespace: 1,
        incarnation: 1,
        configuration_epoch: 0,
        node: 1,
        start_offset: 20,
        metadata_op: 0,
    };
    assert_eq!(
        metadata
            .submit_report_cluster_transition_in_process(&report)
            .now_or_never(),
        None,
        "the report waits for its commit"
    );

    assert!(metadata.check_pending_placement_changes().is_ok());
    assert!(metadata.placement_change_pending());

    let create = metadata
        .prepare_request(placement_request(1, "created", 1))
        .unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &create);

    assert!(matches!(
        metadata.check_pending_placement_changes(),
        Err(IggyError::TransientNotAccepted)
    ));
}

#[test]
fn given_pending_placement_when_admitting_another_batch_should_spread_before_wal_append() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let first = metadata
        .prepare_request(placement_request(1, "first", 4))
        .unwrap();
    assert_eq!(assigned_views(&first), [0, 1, 2, 0]);
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    let second = metadata
        .prepare_request(placement_request(2, "second", 2))
        .unwrap();
    assert_eq!(
        assigned_views(&second),
        [1, 2],
        "admitted assignments reserve load before append can yield"
    );
    assert!(metadata.journal.is_none());
}

#[test]
fn given_a_legacy_topic_without_a_factor_when_extending_should_use_the_original_factor_after_growth()
 {
    for (mut inner, expected_members) in [(learner_fixture(), 0), (movable(), 3)] {
        let metadata = primary_with_clients(NoopBus, Users::default(), inner.clone(), 0, []);
        let extension = WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        };
        metadata.allocator.observe(2);
        let prepare = metadata
            .prepare_request(pat_request(
                2,
                1,
                Operation::CreatePartitions,
                &extension.to_bytes(),
            ))
            .expect("prepare extension");
        let assignments = PersistedCreatePartitionsRequest::decode_from(prepare.body())
            .expect("assigned extension");
        assert_eq!(assignments.partitions[0].members.len(), expected_members);
        assert_eq!(
            assignments.apply(&mut inner, IggyTimestamp::from(20)).code,
            0
        );
        let stored = inner.items[0].topics[0].partitions[2].members;
        assert_eq!(
            stored.map_or(0, |members| usize::from(members.len())),
            expected_members
        );
    }
}

#[test]
fn given_maintenance_when_extending_should_only_refuse_an_existing_legacy_topic() {
    let mut inner = learner_fixture();
    let action = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::MaintainNode { node: 1 },
    );
    assert_eq!(apply_at(&mut inner, &action, client(20)).code, 0);
    let metadata = primary_with_clients(NoopBus, Users::default(), inner, 0, []);
    metadata.set_static_roster(3);
    let extend = |topic| {
        let extension = WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(topic),
            partitions_count: 1,
        };
        metadata.prepare_request(pat_request(
            2,
            1,
            Operation::CreatePartitions,
            &extension.to_bytes(),
        ))
    };
    assert!(matches!(extend(0), Err(IggyError::ClusterOperationActive)));
    assert!(extend(9).is_ok());
}

/// A window lets its node stop, which the next voter group of an open
/// metadata voter change may not survive, cut or not.
#[test]
fn given_an_open_voter_change_when_opening_a_window_on_its_next_group_should_refuse_it() {
    let mut open = learner_fixture();
    for partition in 0..2 {
        partition_mut(&mut open, partition).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
    }
    open.placement_index = PlacementIndex::build(&open.items);
    let removal = resolved_request(
        20,
        open.cluster.revision,
        WireClusterAction::RemoveMetadataVoter {
            node: 2,
            primary_node: 0,
        },
    );
    assert_eq!(apply_at(&mut open, &removal, client(20)).code, 0);
    let mut cancelled = open.clone();
    let cancel = resolved_request(
        21,
        cancelled.cluster.revision,
        WireClusterAction::CancelOperation { operation_id: 20 },
    );
    assert_eq!(apply_at(&mut cancelled, &cancel, client(21)).code, 0);
    for (streams, node, expected) in [
        (open.clone(), 0, Err(IggyError::ClusterOperationActive)),
        (open.clone(), 1, Err(IggyError::ClusterOperationActive)),
        (open, 2, Ok(Operation::ManageClusterResolved)),
        (cancelled, 1, Ok(Operation::ManageClusterResolved)),
    ] {
        let window = ManageClusterRequest {
            request_id: 40,
            expected_revision: streams.cluster.revision,
            action: WireClusterAction::MaintainNode { node },
        }
        .to_bytes();
        let metadata = primary_with_clients(
            NoopBus,
            UsersInner::new().into(),
            streams,
            0,
            [FIRST_CLIENT],
        );
        metadata.set_static_roster(3);
        metadata.mux_stm.users().ensure_root_user("root", "hash");

        let admitted = metadata
            .prepare_request(pat_request(
                FIRST_CLIENT,
                1,
                Operation::ManageCluster,
                &window,
            ))
            .map(|prepare| prepare.header().operation);

        assert_eq!(admitted, expected, "node {node}");
    }
}

#[compio::test]
async fn given_a_departing_voter_when_a_create_needs_all_voters_should_refuse_without_eviction() {
    let mut inner = learner_fixture();
    for partition in 0..2 {
        partition_mut(&mut inner, partition).members = Some(ReplicaSet::new(&[0, 1]).unwrap());
    }
    inner.placement_index = PlacementIndex::build(&inner.items);
    let remove = resolved_request(
        20,
        inner.cluster.revision,
        WireClusterAction::RemoveMetadataVoter {
            node: 2,
            primary_node: 0,
        },
    );
    assert_eq!(apply_at(&mut inner, &remove, client(20)).code, 0);
    let metadata =
        primary_with_clients(ClientSendSpyBus::default(), Users::default(), inner, 0, []);
    metadata.set_default_replication_factor(Some(3));
    metadata
        .on_request(placement_request(2, "during-removal", 1))
        .await;
    let consensus = metadata.consensus.as_ref().unwrap();
    let replies = consensus.message_bus().client_replies.borrow();
    assert_eq!(replies.len(), 1);
    let frame = replies[0].first();
    assert_eq!(
        iggy_binary_protocol::result_code(&frame[size_of::<ReplyHeader>()..]),
        Some(IggyError::TransientNotAccepted.as_code())
    );
    assert_eq!(
        resolve_acting_user_id(Operation::CreateTopic, 2, &metadata.client_table).unwrap(),
        Some(0)
    );
}

#[test]
fn given_a_pending_create_topic_when_admitting_create_partitions_should_refuse_transiently() {
    let add_partitions = || {
        let body = WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::named("pending").unwrap(),
            partitions_count: 1,
        }
        .to_bytes();
        pat_request(2, 1, Operation::CreatePartitions, &body)
    };
    let metadata = placement_metadata();
    assert!(
        metadata.prepare_request(add_partitions()).is_ok(),
        "a topic nobody is creating is apply's TopicNotFound"
    );

    let metadata = placement_metadata();
    let create = metadata
        .prepare_request(placement_request(1, "pending", 2))
        .unwrap();
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &create);
    assert!(matches!(
        metadata.prepare_request(add_partitions()),
        Err(IggyError::TransientNotAccepted)
    ));
}

#[test]
fn given_a_committed_topic_being_deleted_when_admitting_create_partitions_should_refuse_transiently()
 {
    let add_partitions = || {
        let body = WireCreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::named("existing").unwrap(),
            partitions_count: 1,
        }
        .to_bytes();
        pat_request(2, 1, Operation::CreatePartitions, &body)
    };
    let with_topic = || {
        let mut metadata = placement_metadata();
        metadata.mux_stm = Rc::new(TestMux::new((
            users_with_topic_manager(),
            (stream_with_one_partition().into(), ()),
        )));
        metadata
    };

    let metadata = with_topic();
    assert!(
        metadata.prepare_request(add_partitions()).is_ok(),
        "a committed topic that nobody is deleting takes new partitions"
    );

    // A delete of that same topic is in flight. A recreate with another factor
    // follows it, so the committed factor is about to change and placing new
    // partitions against it would commit a factor the topic no longer has.
    let metadata = with_topic();
    let delete_body = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::named("existing").unwrap(),
    }
    .to_bytes();
    let delete = metadata
        .prepare_request(pat_request(1, 1, Operation::DeleteTopic, &delete_body))
        .unwrap();
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &delete);
    assert!(matches!(
        metadata.prepare_request(add_partitions()),
        Err(IggyError::TransientNotAccepted)
    ));
}

/// A header-only prepare that carries `operation`, enough for the admission
/// scanners that read only an op from each pipeline entry.
fn lifecycle_prepare(op: u64, operation: Operation) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = operation;
            header.op = op;
            header.checksum = u128::from(op) << 64;
            header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
        },
    )
}

fn create_partitions_on(topic: &str) -> Message<RoutedRequestHeader> {
    let body = WireCreatePartitionsRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::named(topic).unwrap(),
        partitions_count: 1,
    }
    .to_bytes();
    pat_request(2, 1, Operation::CreatePartitions, &body)
}

#[test]
fn given_an_unrelated_create_topic_in_flight_when_admitting_create_partitions_on_a_committed_topic_should_place_it()
 {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    // A create of an unrelated topic cannot overwrite the committed "existing"
    // topic, so it must not hold a create of that topic's partitions.
    let unrelated = metadata
        .prepare_request(placement_request(1, "unrelated", 2))
        .unwrap();
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &unrelated);
    assert!(
        metadata
            .prepare_request(create_partitions_on("existing"))
            .is_ok(),
        "an unrelated topic create must not block partitions on a committed topic"
    );
}

#[test]
fn given_a_pending_rename_or_shadow_restore_when_admitting_create_partitions_on_a_committed_topic_should_refuse_transiently()
 {
    for operation in [
        Operation::UpdateTopicResolved,
        Operation::UpdateStreamResolved,
        Operation::ShadowTopic,
    ] {
        let mut metadata = placement_metadata();
        metadata.mux_stm = Rc::new(TestMux::new((
            users_with_topic_manager(),
            (stream_with_one_partition().into(), ()),
        )));
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &lifecycle_prepare(1, operation));
        assert!(
            matches!(
                metadata.prepare_request(create_partitions_on("existing")),
                Err(IggyError::TransientNotAccepted)
            ),
            "a pending {operation:?} may change the factor the create reads"
        );
    }
}

#[test]
fn given_a_pending_rename_or_shadow_restore_when_admitting_create_partitions_on_an_absent_topic_should_refuse_transiently()
 {
    for operation in [
        Operation::UpdateTopicResolved,
        Operation::UpdateStreamResolved,
        Operation::ShadowTopic,
    ] {
        let metadata = placement_metadata();
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .pipeline_message(PlaneKind::Metadata, &lifecycle_prepare(1, operation));
        assert!(
            matches!(
                metadata.prepare_request(create_partitions_on("absent")),
                Err(IggyError::TransientNotAccepted)
            ),
            "a pending {operation:?} may resolve the absent target to a topic with a factor"
        );
    }
}

#[test]
fn given_rolled_back_placement_when_admitting_another_batch_should_release_reservations() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let first = metadata
        .prepare_request(placement_request(1, "first", 2))
        .unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    assert_eq!(
        consensus.rollback_pipelined_prepare(first.header()),
        PrepareRollback::Unwound
    );
    let second = metadata
        .prepare_request(placement_request(2, "second", 1))
        .unwrap();
    assert_eq!(assigned_views(&second), [0]);
    assert!(
        !metadata.placement.borrow().contains(first.header()),
        "a create that left the pipeline must not keep its reservation"
    );
}

#[test]
fn given_rejected_create_when_committed_should_release_its_placement_reservations() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let first = metadata
        .prepare_request(placement_request(1, "missing-stream", 2))
        .unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.pop().unwrap();
    });
    let op = first.header().op;
    let reply = metadata.apply_prepare(first);
    assert_ne!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    consensus.advance_commit_max(op);
    consensus.advance_commit_min(op);
    let second = metadata
        .prepare_request(placement_request(2, "next", 1))
        .unwrap();
    assert_eq!(
        assigned_views(&second),
        [0],
        "a committed rejection leaves no partition load"
    );
}

#[test]
fn given_committed_create_when_admitting_another_should_count_it_once() {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    let consensus = metadata.consensus.as_ref().unwrap();
    let first = metadata
        .prepare_request(placement_request(1, "new-topic", 2))
        .unwrap();
    assert_eq!(assigned_views(&first), [1, 2]);
    consensus.pipeline_message(PlaneKind::Metadata, &first);
    consensus.with_pipeline_mut(|pipeline| {
        pipeline.pop().unwrap();
    });
    let op = first.header().op;
    let reply = metadata.apply_prepare(first);
    assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    consensus.advance_commit_max(op);
    consensus.advance_commit_min(op);
    let second = metadata
        .prepare_request(placement_request(2, "next", 1))
        .unwrap();
    assert_eq!(assigned_views(&second), [0]);
}

/// `create` as the metadata primary fills it in for a restore of a
/// topic, under the default frame limit.
fn assigned(
    metadata: &IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux>,
    create: PersistedCreateTopicRequest,
) -> Result<PersistedCreateTopicRequest, IggyError> {
    let mut request = ShadowTopicRequest::RestoreTopic {
        target: ShadowTopicTarget {
            stream_id: 0,
            source: ShadowStream {
                origin: "dc-a".to_owned(),
                cluster_uid: 1,
                stream_id: 0,
            },
            topic_id: 0,
            created_revision: 1,
        },
        create: Box::new(create),
    };
    metadata.assign_shadow_partitions(&mut request, 64 * 1024 * 1024)?;
    let ShadowTopicRequest::RestoreTopic { create, .. } = request else {
        unreachable!()
    };
    Ok(*create)
}

#[test]
fn given_a_shadow_adoption_when_assigning_its_partitions_should_mint_each_within_the_cap() {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    let adoption = |partitions_count| PersistedCreateTopicRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count,
            name: WireName::new("payments").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 1,
    };

    let create = assigned(&metadata, adoption(2)).unwrap();
    let ids: Vec<u32> = create
        .partitions
        .iter()
        .map(|partition| partition.partition_id)
        .collect();
    assert_eq!(ids, [0, 1]);
    assert_ne!(
        create.partitions[0].consensus_group_id,
        create.partitions[1].consensus_group_id
    );
    assert!(
        PersistedCreateTopicRequest::decode_from(&create.to_bytes()).is_ok(),
        "the assigned create encodes as a topic create does"
    );

    metadata.set_partitions_max(2);
    assert!(matches!(
        assigned(&metadata, adoption(2)),
        Err(IggyError::PartitionsLimitReached)
    ));
}

#[test]
fn given_a_restored_geo_topic_when_assigning_its_partitions_should_store_persisted_as_derived() {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    let create = |options: &TopicCreateOptions| PersistedCreateTopicRequest {
        request: WireCreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("payments").unwrap(),
            options: options.to_wire().unwrap(),
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
        initial_segments_count: 1,
    };
    let replicated = OptionValue::explicit(Durability::Replicated.encode().unwrap());
    let persisted = OptionValue::derived(Durability::Persisted.encode().unwrap());

    // The topic object in the bucket records no durability, so a restored
    // create names the default, and the mode of each geo topic caps it.
    for geo_mode in [GeoMode::Geo, GeoMode::GeoTiered, GeoMode::GeoLink] {
        let restored = assigned(
            &metadata,
            create(&TopicCreateOptions {
                topic_type: Some(TopicType::Geo),
                geo_mode: Some(geo_mode),
                ..TopicCreateOptions::default()
            }),
        )
        .unwrap();
        let explicit = resource_options_from_wire(&restored.request.options, true).unwrap();
        let derived = resource_options_from_wire(&restored.derived_options, false).unwrap();
        for key in Durability::KEYS {
            let key = HeaderKey::from(key);
            assert!(!explicit.contains_key(&key), "{geo_mode} {key:?}");
            assert_eq!(derived.get(&key), Some(&persisted), "{geo_mode} {key:?}");
        }
    }

    // A shadow adoption is stored as a normal topic and keeps its block.
    let adopted = assigned(&metadata, create(&TopicCreateOptions::default())).unwrap();
    let explicit = resource_options_from_wire(&adopted.request.options, true).unwrap();
    for key in Durability::KEYS {
        let key = HeaderKey::from(key);
        assert_eq!(explicit.get(&key), Some(&replicated), "{key:?}");
    }
}

#[test]
fn given_unrelated_metadata_inflight_when_over_cap_create_is_invalid_should_defer_it() {
    let mut metadata = placement_metadata();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    metadata.set_partitions_max(1);
    assert!(matches!(
        metadata.admit_partitions(&placement_request(1, "over-cap", 1)),
        Err(IggyError::PartitionsLimitReached)
    ));
    let mut invalid = placement_request(1, "over-cap", 1);
    let mut request = WireCreateTopicRequest::decode_from(invalid.body()).unwrap();
    request.stream_id = WireIdentifier::numeric(99);
    let body = request.to_bytes();
    invalid.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
    assert!(metadata.admit_partitions(&invalid).is_ok());
    let consensus = metadata.consensus.as_ref().unwrap();
    let body = CreateStreamRequest {
        name: WireName::new("unrelated").unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let mut pending = Message::<PrepareHeader>::new(size_of::<PrepareHeader>() + body.len());
    pending.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
    let pending = pending.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::CreateStream;
        header.op = 1;
        header.group = server_common::sharding::METADATA_GROUP;
        header.size = u32::try_from(size_of::<PrepareHeader>() + body.len()).unwrap();
    });
    consensus.pipeline_message(PlaneKind::Metadata, &pending);
    consensus.sequencer().set_sequence(pending.header().op);
    assert!(matches!(
        metadata.admit_partitions(&placement_request(1, "over-cap", 1)),
        Err(IggyError::PartitionsLimitReached)
    ));
    assert!(
        matches!(
            metadata.admit_partitions(&invalid),
            Err(IggyError::TransientNotAccepted)
        ),
        "an unrelated prepared mutation currently defers the missing-stream result"
    );
}

#[test]
fn given_missing_pipeline_entry_when_creating_should_refuse_without_allocating() {
    let metadata = placement_metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.sequencer().set_sequence(1);
    assert!(matches!(
        metadata.prepare_request(placement_request(1, "missing", 2)),
        Err(IggyError::TransientNotAccepted)
    ));
    consensus.sequencer().set_sequence(0);
    let first = metadata
        .prepare_request(placement_request(1, "ready", 1))
        .unwrap();
    let assignments = PersistedCreateTopicRequest::decode_from(first.body())
        .unwrap()
        .partitions;
    assert_eq!(
        assignments[0].consensus_group_id, 1,
        "refusal cannot consume group ids"
    );
    assert_eq!(assignments[0].initial_view, 0);
}

#[test]
fn given_unknown_session_when_creating_should_not_allocate_groups() {
    let metadata = placement_metadata();
    assert!(matches!(
        metadata.prepare_request(placement_request(99, "unauthorized", 2)),
        Err(IggyError::Unauthenticated)
    ));
    let first = metadata
        .prepare_request(placement_request(1, "authorized", 1))
        .unwrap();
    assert_eq!(
        PersistedCreateTopicRequest::decode_from(first.body())
            .unwrap()
            .partitions[0]
            .consensus_group_id,
        1
    );
}

#[test]
fn given_partition_observations_when_creating_should_keep_highest_matching_incarnation() {
    let mut metadata = placement_metadata();
    let streams = stream_with_one_partition_in_view(2);
    let revision = streams
        .items
        .get(0)
        .unwrap()
        .topics
        .get(0)
        .unwrap()
        .partitions[0]
        .created_revision;
    let mut recreated = streams.clone();
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (streams.into(), ()),
    )));
    let namespace = IggyNamespace::new(0, 0, 0);
    metadata.observe_partition_views(&[
        PartitionPlacementView {
            namespace,
            created_revision: revision,
            configuration_epoch: 0,
            view: 6,
        },
        PartitionPlacementView {
            namespace,
            created_revision: revision,
            configuration_epoch: 0,
            view: 4,
        },
        PartitionPlacementView {
            namespace,
            created_revision: revision - 1,
            configuration_epoch: 0,
            view: 100,
        },
        PartitionPlacementView {
            namespace,
            created_revision: revision + 1,
            configuration_epoch: 0,
            view: 101,
        },
    ]);
    let first = metadata
        .prepare_request(placement_request(1, "observed", 1))
        .unwrap();
    assert_eq!(
        assigned_views(&first),
        [1],
        "view 6 keeps load on replica 0 despite older reports"
    );
    metadata.observe_partition_views(&[]);
    let unchanged = metadata
        .prepare_request(placement_request(2, "missing-report", 1))
        .unwrap();
    assert_eq!(assigned_views(&unchanged), [1]);

    assert_eq!(
        apply_with_lifecycle_completion(
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
            },
            &mut recreated,
            IggyTimestamp::now(),
        )
        .code,
        0
    );
    create_topic_in_view(&mut recreated, 2);
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (recreated.into(), ()),
    )));
    metadata.observe_partition_views(&[PartitionPlacementView {
        namespace,
        created_revision: revision,
        configuration_epoch: 0,
        view: 102,
    }]);
    let next = metadata
        .prepare_request(placement_request(3, "recreated", 1))
        .unwrap();
    assert_eq!(
        assigned_views(&next),
        [0],
        "recreation falls back to its own committed view 2"
    );
    metadata.mux_stm = Rc::new(TestMux::default());
    let empty = metadata
        .prepare_request(placement_request(3, "deleted", 1))
        .unwrap();
    assert_eq!(assigned_views(&empty), [0]);
}

/// A new primary inherits a create from the view change with a body that
/// journal repair brought, so it never passed `on_replicate`. The rebuilt
/// pipeline commits it before the placement refresh reads it, and the
/// commit itself counts its consensus groups, so the next create takes new
/// ones.
#[compio::test]
async fn given_an_inherited_create_when_it_commits_before_the_placement_refresh_should_reserve_its_groups()
 {
    const ROOT_CLIENT: u128 = 1;
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join("journal.wal"), 0)
        .await
        .unwrap();
    let primary = || {
        primary_with_clients(
            NoopBus,
            users_with_topic_manager(),
            stream_with_one_partition(),
            TOPIC_MANAGER,
            [],
        )
    };
    let create = |client: u128, name: &str, partitions: u32| {
        create_topic_request_with_count(client, 0, WireIdentifier::numeric(0), name, partitions)
    };
    let groups = |prepare: &Message<PrepareHeader>| -> Vec<u64> {
        PersistedCreateTopicRequest::decode_from(prepare.body())
            .unwrap()
            .partitions
            .iter()
            .map(|partition| partition.consensus_group_id)
            .collect()
    };
    let inherited = primary()
        .prepare_request(create(ROOT_CLIENT, "inherited", 2))
        .unwrap();
    journal.handle().append(inherited.clone()).await.unwrap();
    let mut metadata = primary();
    metadata.journal = Some(journal);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &inherited);
    let header = *inherited.header();
    for replica in [0, 1] {
        let ack = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(
            |_, ack: &mut PrepareOkHeader| {
                *ack = PrepareOkHeader {
                    command: Command::PrepareOk,
                    cluster: header.cluster,
                    replica,
                    view: consensus.view(),
                    op: header.op,
                    timestamp: header.timestamp,
                    parent: header.parent,
                    prepare_checksum: header.checksum,
                    request: header.request,
                    operation: header.operation,
                    group: header.group,
                    size: u32::try_from(size_of::<PrepareOkHeader>()).unwrap(),
                    ..PrepareOkHeader::default()
                };
            },
        );
        metadata.on_ack(ack).await;
    }
    assert_eq!(consensus.commit_min(), header.op);

    let next = metadata
        .prepare_request(create(ROOT_CLIENT + 1, "next", 1))
        .unwrap();
    let inherited_groups = groups(&inherited);
    let assigned = groups(&next)[0];
    assert!(
        inherited_groups.iter().all(|&group| assigned > group),
        "the next create took group {assigned}, the inherited one holds {inherited_groups:?}"
    );
}

#[compio::test]
async fn given_inherited_create_when_summary_missing_should_refuse_then_restore_from_wal() {
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join("journal.wal"), 0)
        .await
        .unwrap();
    let old_primary = placement_metadata();
    let inherited = old_primary
        .prepare_request(placement_request(1, "inherited", 2))
        .unwrap();
    journal.handle().append(inherited.clone()).await.unwrap();
    let mut metadata = placement_metadata();
    metadata.journal = Some(journal);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &inherited);
    assert!(matches!(
        metadata.prepare_request(placement_request(2, "waiting", 1)),
        Err(IggyError::TransientNotAccepted)
    ));
    let reply = metadata
        .submit_request_in_process(placement_request(2, "waiting", 1))
        .await
        .unwrap()
        .try_into_typed::<ReplyHeader>()
        .unwrap();
    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(IggyError::TransientNotAccepted.as_code())
    );
    assert!(!reply.header().has_committed_result());
    metadata.refresh_placement().await;
    let next = metadata
        .prepare_request(placement_request(2, "ready", 1))
        .unwrap();
    let assignments = PersistedCreateTopicRequest::decode_from(next.body())
        .unwrap()
        .partitions;
    assert_eq!(assignments[0].initial_view, 2);
    assert_eq!(
        assignments[0].consensus_group_id, 3,
        "inherited ids must seed the allocator before admission"
    );
}

#[compio::test]
async fn given_missing_placement_summary_when_wire_or_queue_submits_should_reply_58_without_eviction()
 {
    let old_primary = placement_metadata();
    let inherited = old_primary
        .prepare_request(placement_request(1, "inherited", 2))
        .unwrap();
    let metadata = placement_metadata_with_bus(ClientSendSpyBus::default());
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &inherited);
    metadata.on_request(placement_request(2, "wire", 1)).await;
    {
        let replies = consensus.message_bus().client_replies.borrow();
        assert_eq!(replies.len(), 1);
        let frame = replies[0].first();
        let header =
            bytemuck::checked::from_bytes::<ReplyHeader>(&frame[..size_of::<ReplyHeader>()]);
        assert_eq!(header.command, Command::Reply);
        assert!(!header.has_committed_result());
        assert_eq!(
            iggy_binary_protocol::result_code(&frame[size_of::<ReplyHeader>()..]),
            Some(IggyError::TransientNotAccepted.as_code())
        );
    }
    let (queued, receiver) =
        consensus::RequestEntry::with_subscriber(placement_request(3, "queued", 1));
    assert!(consensus.push_queued_request(queued).is_ok());
    metadata.drain_request_queue_into_prepares().await;
    let reply = receiver.await.unwrap();
    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(IggyError::TransientNotAccepted.as_code())
    );
    assert!(!reply.header().has_committed_result());
    assert_eq!(metadata.allocator.highest(), 0);
    assert_eq!(
        resolve_acting_user_id(Operation::CreateTopic, 2, &metadata.client_table).unwrap(),
        Some(0)
    );
    assert_eq!(
        resolve_acting_user_id(Operation::CreateTopic, 3, &metadata.client_table).unwrap(),
        Some(0)
    );
}

/// A body the primary cannot decode is no admission refusal: a result code
/// would only make the client resend it, so the client is evicted.
#[compio::test]
async fn given_an_undecodable_request_when_received_should_evict_the_client() {
    const CLIENT: u128 = 1;
    let metadata = placement_metadata_with_bus(ClientSendSpyBus::default());

    metadata
        .on_request(update_resource_request(CLIENT, &[u8::MAX]))
        .await;
    let relayed = metadata
        .submit_request_in_process(update_resource_request(CLIENT + 1, &[u8::MAX]))
        .await
        .unwrap();
    assert_eq!(
        relayed.header().command,
        Command::Eviction,
        "a relayed request gets the eviction for its home shard to send"
    );
    // Queued requests are projected only at promotion.
    let consensus = metadata.consensus.as_ref().unwrap();
    let queued = consensus::RequestEntry::new(update_resource_request(CLIENT + 2, &[u8::MAX]));
    assert!(consensus.push_queued_request(queued).is_ok());
    metadata.drain_request_queue_into_prepares().await;

    let bus = consensus.message_bus();
    let commands: Vec<Command> = bus
        .client_replies
        .borrow()
        .iter()
        .map(|reply| {
            let frame = reply.first();
            bytemuck::checked::from_bytes::<GenericHeader>(&frame[..size_of::<GenericHeader>()])
                .command
        })
        .collect();
    assert_eq!(commands, [Command::Eviction, Command::Eviction]);
    assert_eq!(*bus.client_sends.borrow(), [CLIENT, CLIENT + 2]);
    assert_eq!(consensus.pipeline_len(), 0);
}

#[compio::test]
async fn given_wrong_canonical_wal_body_when_refreshing_placement_should_keep_admission_closed() {
    let directory = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&directory.path().join("journal.wal"), 0)
        .await
        .unwrap();
    let source = placement_metadata();
    let expected = source
        .prepare_request(placement_request(1, "expected", 2))
        .unwrap();
    let different = source
        .prepare_request(placement_request(2, "different", 1))
        .unwrap();
    assert_eq!(expected.header().op, different.header().op);
    assert_ne!(expected.header().checksum, different.header().checksum);
    journal.handle().append(different).await.unwrap();
    let mut metadata = placement_metadata();
    metadata.journal = Some(journal);
    metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &expected);
    metadata.refresh_placement().await;
    assert!(matches!(
        metadata.prepare_request(placement_request(3, "blocked", 1)),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(
        metadata.allocator.highest(),
        0,
        "an op-only WAL match must not supply assignment ids"
    );
}

#[compio::test]
async fn given_replaced_pipeline_create_when_refreshing_should_discard_old_summary() {
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = placement_metadata();
    metadata.journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    let consensus = metadata.consensus.as_ref().unwrap();
    let old = metadata
        .prepare_request(placement_request(1, "old", 2))
        .unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &old);
    assert_eq!(
        consensus.rollback_pipelined_prepare(old.header()),
        PrepareRollback::Unwound
    );
    let source = placement_metadata();
    let replacement = source
        .prepare_request(placement_request(2, "replacement", 1))
        .unwrap();
    consensus.pipeline_message(PlaneKind::Metadata, &replacement);
    metadata
        .journal
        .as_ref()
        .unwrap()
        .handle()
        .append(replacement)
        .await
        .unwrap();
    assert!(matches!(
        metadata.prepare_request(placement_request(3, "blocked", 1)),
        Err(IggyError::TransientNotAccepted)
    ));
    metadata.refresh_placement().await;
    let next = metadata
        .prepare_request(placement_request(3, "ready", 1))
        .unwrap();
    assert_eq!(
        assigned_views(&next),
        [1],
        "only the replacement's one assignment remains reserved"
    );
}

#[test]
fn prepare_request_stamps_create_topic_from_client_table_not_wire() {
    // `CreateTopic` is the projection that reaches `build_prepare_message`
    // through the post-stamp `header` copy, so the built prepare must carry
    // the ClientTable identity, not the (bogus) wire value. This pins the
    // stamp-then-re-read ordering: a hoist would ship the untrusted wire
    // value.
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    const WIRE_USER: u32 = 999;
    let plane = metadata_plane();
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    let prepare = plane
        .prepare_request(create_topic_request(CLIENT, WIRE_USER))
        .expect("CreateTopic is client-allowed");
    assert_eq!(
        prepare.header().operation,
        Operation::CreateTopicWithAssignments,
        "CreateTopic projects to the enriched form"
    );
    assert_eq!(
        prepare.header().user_id,
        ACTING_USER,
        "prepare must carry the ClientTable identity, not the wire value"
    );
}

#[test]
fn prepare_request_stamps_create_topic_message_expiry_default() {
    // A `CreateTopic` without an explicit `message_expiry` option must be
    // resolved at primary admission to the build default, riding the
    // derived block, so the replicated prepare -- and thus every
    // replica's commit -- holds a concrete expiry.
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    let plane = metadata_plane();
    plane
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();

    // `create_topic_request` builds the body with no options at all.
    let prepare = plane
        .prepare_request(create_topic_request(CLIENT, ACTING_USER))
        .expect("CreateTopic is client-allowed");
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..prepare.header().size as usize];
    let persisted = PersistedCreateTopicRequest::decode_from(body)
        .expect("create topic with assignments prepare must decode");
    assert!(
        persisted.request.options.is_empty(),
        "a client that sent no options gets an empty explicit block"
    );
    let derived = iggy_common::TopicCreateOptions::parse(&persisted.derived_options)
        .expect("derived block parses against the catalog");
    assert_eq!(
        derived.message_expiry,
        Some(iggy_common::IggyExpiry::from(
            iggy_common::DEFAULT_MESSAGE_EXPIRY
        )),
        "ServerDefault expiry must be resolved into the derived block at admission"
    );
    assert_eq!(
        persisted.partitions.len(),
        1,
        "absent partitions_count defaults to one partition"
    );
}
