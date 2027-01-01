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

#![expect(unused_results, reason = "setup steps discard what they installed")]

use super::*;
use crate::stm::StateHandler;
use crate::stm::consumer_group::CreateConsumerGroupRequest as ReplicatedCreateConsumerGroupRequest;
use crate::stm::migration::{
    ExportPhase, ExportRecord, FrozenMetadata, ImportRecord, MigrationRequest, MigrationRole,
};
use crate::stm::result::CreateConsumerGroupResult;
use iggy_binary_protocol::requests::cluster::{ManageClusterRequest, WireImportConsumerGroup};
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{WireEncode, WireIdentifier, WireName, WireOptions};
use iggy_common::{Durability, StreamCreateOptions, TopicType};
use std::collections::BTreeMap;

#[test]
fn given_owed_deletions_when_importing_should_preserve_each_watermark_and_check_retries() {
    let mut state = importing_state();
    install(&mut state, &stream_step(0, "source")).unwrap();
    let mut step = topic_step(0, 0, "orders", 2);
    let WireImportStep::Topic(topic) = &mut step else {
        unreachable!()
    };
    topic.deleted_up_to_offsets = vec![0, 42];
    install(&mut state, &step).unwrap();
    let partitions = &state.items[0].topics[0].partitions;
    assert_eq!(partitions[0].migration_start_offset(), 0);
    assert_eq!(partitions[1].deleted_up_to_offset, 42);
    assert_eq!(partitions[1].migration_start_offset(), 43);
    assert!(matches!(install(&mut state, &step), Ok(Installed::Already)));
    let changed = topic_step(0, 0, "orders", 2);
    assert!(matches!(
        install(&mut state, &changed),
        Err(ImportRefusal::Occupied)
    ));
}

#[test]
fn given_sparse_ids_when_installing_should_keep_every_id_and_hole() {
    let mut state = importing_state();

    install(&mut state, &stream_step(3, "orders")).expect("stream 3 installs");
    install(&mut state, &stream_step(7, "billing")).expect("stream 7 installs");
    install(&mut state, &topic_step(3, 2, "eu", 2)).expect("topic 2 installs");
    install(&mut state, &topic_step(3, 5, "us", 1)).expect("topic 5 installs");

    let stream = state.items.get(3).expect("stream 3");
    assert_eq!(&*stream.name, "orders");
    assert_eq!(stream.created_at.as_micros(), 1_000 + 3);
    assert_eq!(
        stream.topics.iter().map(|(id, _)| id).collect::<Vec<_>>(),
        vec![2, 5]
    );
    let topic = stream.topics.get(2).expect("topic 2");
    assert_eq!(topic.created_at.as_micros(), 2_000 + 2);
    assert_eq!(topic.partitions.len(), 2);
    assert_eq!(
        state.items.iter().map(|(id, _)| id).collect::<Vec<_>>(),
        vec![3, 7]
    );
    assert_eq!(state.items.vacant_key(), 0);
    assert_eq!(stream.topics.vacant_key(), 0);
    assert_eq!(state.index.get("billing"), Some(&7));
    assert_eq!(state.catalog_counts.topics, 2);

    let reply = StateHandler::apply(
        &CreateStreamRequest {
            name: name("later"),
            options: WireOptions::empty(),
        },
        &mut state,
        IggyTimestamp::from(9_000),
    );
    assert_eq!(reply.code, 0);
    assert_eq!(state.index.get("later"), Some(&0));
}

#[test]
fn given_a_topic_whose_highest_group_was_deleted_when_installing_should_keep_the_counter() {
    let mut state = importing_state();
    install(&mut state, &stream_step(1, "orders")).expect("stream installs");
    install(&mut state, &topic_step(1, 0, "eu", 1)).expect("topic installs");

    install(
        &mut state,
        &groups_step(1, 0, &[(1, "audit"), (4, "billing")], 9),
    )
    .expect("groups install");

    let topic = state
        .items
        .get(1)
        .and_then(|stream| stream.topics.get(0))
        .expect("topic");
    assert_eq!(
        topic.consumer_groups.keys().copied().collect::<Vec<_>>(),
        vec![1, 4]
    );
    assert_eq!(topic.consumer_group_index.get("billing"), Some(&4));
    assert_eq!(topic.next_consumer_group_id, 9);
    assert_eq!(state.catalog_counts.consumer_groups, 2);

    let reply = StateHandler::apply(
        &ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                name: name("later"),
            },
            created_revision: None,
        },
        &mut state,
        IggyTimestamp::from(9_000),
    );
    assert_eq!(reply.code, u32::from(CreateConsumerGroupResult::Ok));
    let after = state
        .items
        .get(1)
        .and_then(|stream| stream.topics.get(0))
        .expect("topic");
    assert_eq!(after.consumer_group_index.get("later"), Some(&9));
    assert_eq!(after.next_consumer_group_id, 10);
}

#[test]
fn given_an_installed_step_when_sending_it_again_should_change_nothing() {
    let mut state = importing_state();
    let steps = [
        stream_step(2, "orders"),
        topic_step(2, 1, "eu", 2),
        groups_step(2, 1, &[(0, "audit")], 3),
    ];
    for step in &steps {
        assert!(matches!(install(&mut state, step), Ok(Installed::New(_))));
    }
    let revision = state.revision;

    for step in &steps {
        assert_eq!(install(&mut state, step), Ok(Installed::Already));
    }

    assert_eq!(state.revision, revision);
    assert_eq!(state.catalog_counts.topics, 1);
    assert_eq!(state.catalog_counts.consumer_groups, 1);
}

#[test]
fn given_an_occupied_slot_when_installing_another_entry_should_refuse_it() {
    let mut state = importing_state();
    install(&mut state, &stream_step(2, "orders")).expect("stream installs");
    install(&mut state, &topic_step(2, 1, "eu", 2)).expect("topic installs");
    install(&mut state, &groups_step(2, 1, &[(0, "audit")], 3)).expect("groups install");

    assert_eq!(
        install(&mut state, &stream_step(2, "billing")),
        Err(ImportRefusal::Occupied)
    );
    assert_eq!(
        install(&mut state, &topic_step(2, 1, "us", 2)),
        Err(ImportRefusal::Occupied)
    );
    assert_eq!(
        install(&mut state, &topic_step(2, 1, "eu", 3)),
        Err(ImportRefusal::Occupied)
    );
    assert_eq!(
        install(&mut state, &groups_step(2, 1, &[(0, "audit")], 4)),
        Err(ImportRefusal::GroupsDiffer)
    );
    assert_eq!(state.index.get("billing"), None);
}

#[test]
fn given_a_name_taken_in_its_scope_when_installing_should_refuse_it() {
    let mut state = importing_state();
    install(&mut state, &stream_step(2, "orders")).expect("stream installs");
    install(&mut state, &topic_step(2, 1, "eu", 1)).expect("topic installs");

    assert_eq!(
        install(&mut state, &stream_step(3, "orders")),
        Err(ImportRefusal::DuplicateName)
    );
    assert_eq!(
        install(&mut state, &topic_step(2, 4, "eu", 1)),
        Err(ImportRefusal::DuplicateName)
    );
    assert_eq!(
        install(
            &mut state,
            &groups_step(2, 1, &[(0, "audit"), (1, "audit")], 2)
        ),
        Err(ImportRefusal::DuplicateName)
    );
    assert!(state.items.get(3).is_none());
}

#[test]
fn given_ids_beyond_the_bounds_when_installing_should_refuse_them() {
    let mut state = importing_state();
    let far = u32::try_from(MAX_IMPORT_SLOT_GAP + 1).expect("fits u32");
    let out_of_range = u32::try_from(MAX_STREAMS).expect("fits u32");
    install(&mut state, &stream_step(0, "orders")).expect("stream installs");

    assert_eq!(
        install(&mut state, &stream_step(far + 1, "far")),
        Err(ImportRefusal::SparseSlot)
    );
    assert_eq!(
        install(&mut state, &stream_step(out_of_range, "huge")),
        Err(ImportRefusal::StreamIdOutOfRange)
    );
    assert_eq!(
        install(
            &mut state,
            &topic_step(0, u32::try_from(MAX_TOPICS).expect("fits u32"), "eu", 1)
        ),
        Err(ImportRefusal::TopicIdOutOfRange)
    );
    assert_eq!(
        install(&mut state, &topic_step(9, 0, "eu", 1)),
        Err(ImportRefusal::MissingParent)
    );
    assert_eq!(state.items.len(), 1);
}

#[test]
fn given_a_topic_the_primary_did_not_assign_when_installing_should_refuse_it() {
    let mut state = importing_state();
    install(&mut state, &stream_step(0, "orders")).expect("stream installs");
    let mut unassigned = topic_step(0, 1, "eu", 2);
    if let WireImportStep::Topic(topic) = &mut unassigned {
        topic.partitions.clear();
    }

    assert_eq!(
        install(&mut state, &unassigned),
        Err(ImportRefusal::Malformed)
    );
    assert_eq!(state.catalog_counts.topics, 0);
}

#[test]
fn given_groups_that_contradict_their_counter_when_installing_should_refuse_them() {
    let mut state = importing_state();
    install(&mut state, &stream_step(0, "orders")).expect("stream installs");
    install(&mut state, &topic_step(0, 0, "eu", 1)).expect("topic installs");

    for groups in [
        groups_step(0, 0, &[(4, "audit")], 4),
        groups_step(0, 0, &[(4, "audit"), (1, "billing")], 9),
        groups_step(0, 0, &[], MAX_IMPORT_GROUP_COUNTER + 1),
    ] {
        assert_eq!(
            install(&mut state, &groups),
            Err(ImportRefusal::GroupCounter)
        );
    }
    install(
        &mut state,
        &groups_step(0, 0, &[], MAX_IMPORT_GROUP_COUNTER),
    )
    .expect("the largest counter installs");
}

#[test]
fn given_a_feature_outside_the_profile_when_installing_should_refuse_it() {
    let mut state = importing_state();
    install(&mut state, &stream_step(0, "orders")).expect("stream installs");
    let with = |change: fn(&mut TopicCreateOptions)| {
        let mut options = profile_options();
        change(&mut options);
        let mut step = topic_step(0, 1, "eu", 1);
        if let WireImportStep::Topic(topic) = &mut step {
            topic.derived_options = options.to_wire().expect("options encode");
        }
        step
    };

    let cases = [
        (
            with(|options| options.tiered_storage = Some(true)),
            UnsupportedFeature::TieredStorage,
        ),
        (
            with(|options| options.topic_type = Some(TopicType::Geo)),
            UnsupportedFeature::Geo,
        ),
        (
            with(|options| options.durability = Durability::Replicated),
            UnsupportedFeature::Durability,
        ),
        (
            with(|options| options.consumer_offset_durability = Durability::Replicated),
            UnsupportedFeature::Durability,
        ),
        (
            with(|options| options.replication_factor = Some(1)),
            UnsupportedFeature::ReplicationFactor,
        ),
    ];
    for (step, feature) in cases {
        assert_eq!(
            install(&mut state, &step),
            Err(ImportRefusal::Unsupported(feature))
        );
    }
    let mut single_member = topic_step(0, 1, "eu", 1);
    if let WireImportStep::Topic(topic) = &mut single_member {
        topic.partitions[0].members = vec![0];
    }
    assert_eq!(
        install(&mut state, &single_member),
        Err(ImportRefusal::Unsupported(
            UnsupportedFeature::ReplicationFactor
        ))
    );
    let encrypted = WireImportStep::Stream(WireImportStream {
        stream_id: 1,
        created_at_us: 1,
        name: name("secret"),
        options: StreamCreateOptions {
            encryption_key: None,
            raw: BTreeMap::from([("encryption_key".to_owned(), "key".to_owned())]),
        }
        .to_wire()
        .expect("options encode"),
    });
    assert_eq!(
        install(&mut state, &encrypted),
        Err(ImportRefusal::Unsupported(UnsupportedFeature::Encryption))
    );
    assert!(
        state
            .items
            .get(0)
            .is_some_and(|stream| stream.topics.is_empty())
    );
}

#[test]
fn given_an_empty_topic_when_installing_should_create_it_without_assignments() {
    let mut state = importing_state();
    install(&mut state, &stream_step(0, "orders")).expect("stream");
    let step = topic_step(0, 1, "empty", 0);
    assert_eq!(
        import_partitions_to_assign(&resolved(step.clone()), 1 << 20),
        Ok(Some(0))
    );
    install(&mut state, &step).expect("empty topic");
    assert!(
        state.items.get(0).expect("stream").topics[1]
            .partitions
            .is_empty()
    );
}

#[test]
fn given_a_topic_step_when_the_primary_admits_it_should_assign_and_record_its_groups() {
    let mut unassigned = resolved(topic_step(0, 1, "eu", 3));
    if let WireClusterAction::ImportCatalog(import) = &mut unassigned.request.action
        && let WireImportStep::Topic(topic) = &mut import.step
    {
        topic.partitions.clear();
    }
    let assigned = resolved(topic_step(0, 1, "eu", 3));

    assert_eq!(
        import_partitions_to_assign(&unassigned, 1 << 20),
        Ok(Some(3))
    );
    assert_eq!(
        import_partitions_to_assign(&unassigned, 300),
        Err(IggyError::TooBigMessagePayload)
    );
    assert_eq!(
        import_partitions_to_assign(&assigned, 1 << 20),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        import_partitions_to_assign(&resolved(stream_step(0, "orders")), 1 << 20),
        Ok(None)
    );
    set_import_assignments(&mut unassigned, assigned_partitions(&assigned));
    assert_eq!(unassigned, assigned);
    assert_eq!(
        imported_consensus_group_ceiling(&assigned.to_bytes()),
        Some(64 + 2 + 1)
    );
    assert_eq!(
        imported_consensus_group_ceiling(&resolved(stream_step(0, "orders")).to_bytes()),
        None
    );
}

#[test]
fn given_no_closed_import_when_applying_a_step_should_refuse_it() {
    let mut state = importing_state();
    let import = WireImportCatalog {
        operation_id: 1,
        generation: 1,
        step: stream_step(0, "orders"),
    };

    let reply = apply_import_catalog(&mut state, &import);
    state.apply_context.user_id = 7;
    let not_root = apply_import_catalog(&mut state, &import);

    assert_eq!(
        reply.code,
        u32::from(ManageClusterResult::OperationNotFound)
    );
    assert_eq!(not_root.code, u32::from(ManageClusterResult::Unauthorized));
    assert!(state.items.is_empty());
}

#[test]
fn given_an_import_when_a_topic_is_created_inside_or_outside_its_window_should_take_imports_only_inside()
 {
    let begin = 10;
    let open = 40;
    let cases = [
        (ImportPhase::Closed, 0, 11, true),
        (ImportPhase::Closed, 0, 10, false),
        (ImportPhase::Closed, 0, 9, false),
        (ImportPhase::Prepared, 30, 25, true),
        (ImportPhase::Opened, open, 39, true),
        (ImportPhase::Opened, open, 40, false),
        (ImportPhase::Opened, open, 41, false),
    ];
    for (phase, updated_op, created_op, expected) in cases {
        let operation = MigrationOperation {
            updated_op: updated_op.max(begin),
            ..import_operation(begin, phase)
        };

        assert_eq!(
            created_during_import(&operation, created_op),
            expected,
            "{phase:?} topic at op {created_op}"
        );
    }
}

#[test]
fn given_an_export_when_a_topic_was_created_after_it_began_should_not_take_imports() {
    let operation = MigrationOperation {
        role: MigrationRole::Export(ExportRecord {
            deadline_us: None,
            verifier: None,
            proof: None,
            phase: ExportPhase::Capturing,
            catalog_revision: 0,
            metadata: FrozenMetadata {
                configuration_epoch: 0,
                voters: Vec::new(),
            },
            groups: BTreeMap::new(),
            sealed_groups: 0,
            unsealed_groups: 0,
            unseal_acked_groups: 0,
            seal_request: None,
            final_manifest: None,
            decision: None,
        }),
        ..import_operation(10, ImportPhase::Closed)
    };

    assert!(!created_during_import(&operation, 11));
}

fn import_operation(operation_id: u64, phase: ImportPhase) -> MigrationOperation {
    MigrationOperation {
        operation_id,
        migration_id: 1,
        generation: 1,
        peer_cluster: 2,
        request: MigrationRequest {
            request_id: 3,
            expected_revision: 0,
        },
        subject_node: 0,
        created_at_us: 0,
        updated_op: operation_id,
        role: MigrationRole::Import(ImportRecord {
            aborted: None,
            phase,
            manifest: [1; 32],
            verification_key: [2; 32],
            prepared: None,
            opened: None,
            groups: BTreeMap::new(),
        }),
    }
}

fn importing_state() -> StreamsInner {
    let mut state = StreamsInner::new();
    state.apply_context.metadata_op = 5;
    state
}

fn name(value: &str) -> WireName {
    WireName::new(value).expect("valid name")
}

fn profile_options() -> TopicCreateOptions {
    TopicCreateOptions {
        durability: Durability::Persisted,
        consumer_offset_durability: Durability::Persisted,
        replication_factor: Some(3),
        ..TopicCreateOptions::default()
    }
}

fn stream_step(stream_id: u32, stream_name: &str) -> WireImportStep {
    WireImportStep::Stream(WireImportStream {
        stream_id,
        created_at_us: 1_000 + u64::from(stream_id),
        name: name(stream_name),
        options: WireOptions::empty(),
    })
}

fn topic_step(stream_id: u32, topic_id: u32, topic_name: &str, partitions: u32) -> WireImportStep {
    WireImportStep::Topic(WireImportTopic {
        topic_id,
        created_at_us: 2_000 + u64::from(topic_id),
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: partitions,
            name: name(topic_name),
            options: WireOptions::empty(),
        },
        deleted_up_to_offsets: vec![0; partitions as usize],
        derived_options: profile_options().to_wire().expect("options encode"),
        partitions: (0..partitions)
            .map(|partition_id| CreatedPartitionAssignment {
                partition_id,
                consensus_group_id: u64::from(topic_id) * 64 + u64::from(partition_id) + 1,
                initial_view: 0,
                members: vec![0, 1, 2],
            })
            .collect(),
    })
}

fn groups_step(
    stream_id: u32,
    topic_id: u32,
    groups: &[(u32, &str)],
    next_consumer_group_id: u64,
) -> WireImportStep {
    WireImportStep::ConsumerGroups(WireImportConsumerGroups {
        stream_id,
        topic_id,
        next_consumer_group_id,
        groups: groups
            .iter()
            .map(|&(group_id, group_name)| WireImportConsumerGroup {
                group_id,
                name: name(group_name),
            })
            .collect(),
    })
}

fn resolved(step: WireImportStep) -> ManageClusterResolvedRequest {
    ManageClusterResolvedRequest {
        static_roster: 0b111,
        request: ManageClusterRequest {
            request_id: 1,
            expected_revision: 0,
            action: WireClusterAction::ImportCatalog(WireImportCatalog {
                operation_id: 1,
                generation: 1,
                step,
            }),
        },
    }
}

fn assigned_partitions(resolved: &ManageClusterResolvedRequest) -> Vec<CreatedPartitionAssignment> {
    import_topic(resolved).map_or_else(Vec::new, |topic| topic.partitions.clone())
}

#[test]
fn given_an_exhausted_imported_counter_when_creating_a_group_should_leave_the_catalog_unchanged() {
    let mut state = importing_state();
    install(&mut state, &stream_step(1, "orders")).expect("stream");
    install(&mut state, &topic_step(1, 0, "eu", 1)).expect("topic");
    install(
        &mut state,
        &groups_step(1, 0, &[], MAX_IMPORT_GROUP_COUNTER),
    )
    .expect("counter");
    let reply = StateHandler::apply(
        &ReplicatedCreateConsumerGroupRequest {
            request: CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(1),
                topic_id: WireIdentifier::numeric(0),
                name: name("later"),
            },
            created_revision: None,
        },
        &mut state,
        IggyTimestamp::from(9_000),
    );
    assert_eq!(
        reply.code,
        u32::from(CreateConsumerGroupResult::TooManyConsumerGroups)
    );
    let topic = &state.items.get(1).expect("stream").topics[0];
    assert!(topic.consumer_groups.is_empty());
    assert_eq!(topic.next_consumer_group_id, MAX_IMPORT_GROUP_COUNTER);
}

#[test]
fn given_a_catalog_retry_when_options_change_should_refuse_both_kinds_of_entry() {
    let mut state = importing_state();
    let mut stream = stream_step(0, "orders");
    let mut topic = topic_step(0, 0, "eu", 1);
    install(&mut state, &stream).expect("stream");
    install(&mut state, &topic).expect("topic");
    if let WireImportStep::Stream(entry) = &mut stream {
        let options = StreamCreateOptions {
            raw: BTreeMap::from([("custom".to_owned(), "value".to_owned())]),
            ..StreamCreateOptions::default()
        };
        entry.options = options.to_wire().expect("stream options");
    }
    if let WireImportStep::Topic(entry) = &mut topic {
        let mut options = profile_options();
        options.message_expiry = Some(iggy_common::IggyExpiry::from(60_000));
        entry.derived_options = options.to_wire().expect("topic options");
    }
    assert_eq!(install(&mut state, &stream), Err(ImportRefusal::Occupied));
    assert_eq!(install(&mut state, &topic), Err(ImportRefusal::Occupied));
}
