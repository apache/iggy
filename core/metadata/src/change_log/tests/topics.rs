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

#[test]
fn given_created_topic_when_applying_should_record_its_partitions_and_created_op() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 3),
    );
    let op = harness.last_op();

    let stream = harness.stream(0);
    let topic = &stream.topics[0];
    assert_eq!(topic.created_op, op);
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::TopicCreated(WireTopicBody {
            key: WireTopicKey {
                stream: WireStreamKey::from(&stream),
                topic_id: 0,
                topic_created_op: op,
            },
            created_at: topic.created_at.as_micros(),
            name: name("events"),
            partitions_count: 3,
            options: read_projection(OptionsScope::Topic, &topic.options),
        })]
    );
}

#[test]
fn given_reused_topic_id_when_recreating_should_have_distinct_created_op() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    let first = harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 0),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::DeleteTopic,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    );

    let second = harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 0),
    );

    let (first, second) = (decoded(&first), decoded(&second));
    let ([WireMetadataChange::TopicCreated(first)], [WireMetadataChange::TopicCreated(second)]) =
        (first.as_slice(), second.as_slice())
    else {
        panic!("each create records one topic");
    };
    assert_eq!(first.key.topic_id, second.key.topic_id);
    assert_ne!(first.key.topic_created_op, second.key.topic_created_op);
}

#[test]
fn given_topic_patch_when_values_change_should_record_topic_updated_and_nothing_when_equal() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 1),
    );
    let patch = |name: &str| UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: Some(WireName::new(name).expect("valid name")),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };

    let equal = harness.commit(
        ROOT_CALLER,
        Operation::UpdateTopicResolved,
        &patch("events"),
    );
    let renamed = harness.commit(ROOT_CALLER, Operation::UpdateTopicResolved, &patch("audit"));

    let stream = harness.stream(0);
    assert_eq!(equal, NO_CHANGES);
    assert_eq!(
        decoded(&renamed),
        [WireMetadataChange::TopicUpdated(
            topic_body(&stream, &stream.topics[0]).expect("valid topic")
        )]
    );
}

#[test]
fn given_two_phase_topic_delete_when_completing_should_record_requested_op_and_requester() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 2),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", Some(topic_grant(0, 0))),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("bob", Some(managing_topics())),
    );
    let stream = harness.stream(0);
    let topic_key = stream.topic_key(&stream.topics[0]);
    let topic_created_at = stream.topics[0].created_at.as_micros();
    let bob = Caller {
        client: CLIENT_B,
        user_id: BOB,
        session: harness.register(CLIENT_B, BOB),
    };

    let intent = harness.commit(
        bob,
        Operation::DeleteTopic,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    );
    let intent_op = harness.last_op();
    let partial = harness.complete_lifecycle(intent_op, &[0]);
    let completed = harness.complete_lifecycle(intent_op, &[1]);

    assert_eq!(intent, NO_CHANGES, "the topic still exists at the intent");
    assert_eq!(partial, NO_CHANGES, "a partial batch finishes nothing");
    let alice = harness.user(ALICE);
    assert_eq!(
        decoded(&completed),
        [
            WireMetadataChange::TopicDeleted(WireTopicDeletedBody {
                key: topic_key,
                created_at: topic_created_at,
                name: name("events"),
                requested_op: Some(intent_op),
            }),
            WireMetadataChange::UserPermissionsUpdated(WireUserPermissionsBody {
                key: WireUserKey::from(&alice),
                username: name("alice"),
                permissions: alice.permissions.as_deref().map(permissions_to_wire),
                reason: WirePermissionsUpdatedReason::ResourceDeleted,
            }),
        ]
    );
    assert_eq!(actors(&completed), [Some(BOB), Some(BOB)]);
}

#[test]
fn given_partitions_added_and_removed_when_applying_should_record_counts_and_removed_tail() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 1),
    );
    let topic_key = {
        let stream = harness.stream(0);
        stream.topic_key(&stream.topics[0])
    };

    let added = harness.commit(
        ROOT_CALLER,
        Operation::CreatePartitionsWithAssignments,
        &CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 2,
            },
            partitions: assignments(2, 10),
        },
    );
    let intent = harness.commit(
        ROOT_CALLER,
        Operation::DeletePartitions,
        &DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 2,
        },
    );
    let intent_op = harness.last_op();
    let removed = harness.complete_lifecycle(intent_op, &[1, 2]);

    assert_eq!(
        decoded(&added),
        [WireMetadataChange::PartitionsChanged(
            WirePartitionsChangedBody {
                topic: topic_key,
                partitions_count: 3,
                removed_partition_ids: vec![],
                requested_op: None,
            }
        )]
    );
    assert_eq!(intent, NO_CHANGES);
    assert_eq!(
        decoded(&removed),
        [WireMetadataChange::PartitionsChanged(
            WirePartitionsChangedBody {
                topic: topic_key,
                partitions_count: 1,
                removed_partition_ids: vec![1, 2],
                requested_op: Some(intent_op),
            }
        )]
    );
}

fn managing_topics() -> WirePermissions {
    WirePermissions {
        global: WireGlobalPermissions {
            manage_topics: true,
            read_topics: true,
            ..no_global()
        },
        streams: Vec::new(),
    }
}

fn topic_grant(stream_id: u32, topic_id: u32) -> WirePermissions {
    WirePermissions {
        global: no_global(),
        streams: vec![WireStreamPermissions {
            stream_id,
            manage_stream: false,
            read_stream: true,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: false,
            topics: vec![WireTopicPermissions {
                topic_id,
                manage_topic: false,
                read_topic: true,
                poll_messages: true,
                send_messages: false,
            }],
        }],
    }
}
