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
fn given_consumer_group_lifecycle_when_applying_should_record_counts_after_each_change() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateTopicWithAssignments,
        &create_topic("events", 0),
    );
    let topic_key = {
        let stream = harness.stream(0);
        stream.topic_key(&stream.topics[0])
    };

    let first = harness.commit(
        ROOT_CALLER,
        Operation::CreateConsumerGroup,
        &create_group("billing"),
    );
    let second = harness.commit(
        ROOT_CALLER,
        Operation::CreateConsumerGroup,
        &create_group("shipping"),
    );
    let deleted = harness.commit(
        ROOT_CALLER,
        Operation::DeleteConsumerGroup,
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        },
    );

    assert_eq!(
        [decoded(&first), decoded(&second), decoded(&deleted)],
        [
            vec![WireMetadataChange::ConsumerGroupCreated(
                WireConsumerGroupCreatedBody {
                    topic: topic_key,
                    group_id: 0,
                    name: name("billing"),
                    consumer_groups_count: 1,
                }
            )],
            vec![WireMetadataChange::ConsumerGroupCreated(
                WireConsumerGroupCreatedBody {
                    topic: topic_key,
                    group_id: 1,
                    name: name("shipping"),
                    consumer_groups_count: 2,
                }
            )],
            vec![WireMetadataChange::ConsumerGroupDeleted(
                WireConsumerGroupDeletedBody {
                    topic: topic_key,
                    group_id: 0,
                    name: name("billing"),
                    consumer_groups_count: 1,
                    requested_op: None,
                }
            )],
        ]
    );
}

#[test]
fn given_group_on_partitions_when_delete_completes_should_record_requested_op() {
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
    harness.commit(
        ROOT_CALLER,
        Operation::CreateConsumerGroup,
        &create_group("billing"),
    );

    let intent = harness.commit(
        ROOT_CALLER,
        Operation::DeleteConsumerGroup,
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
        },
    );
    let intent_op = harness.last_op();
    let completed = harness.complete_lifecycle(intent_op, &[0]);

    assert_eq!(intent, NO_CHANGES);
    let records = decoded(&completed);
    let [WireMetadataChange::ConsumerGroupDeleted(body)] = records.as_slice() else {
        panic!("the completion records the group delete");
    };
    assert_eq!(body.requested_op, Some(intent_op));
    assert_eq!(body.consumer_groups_count, 0);
    assert_eq!(actors(&completed), [Some(ROOT)]);
}

#[test]
fn given_new_member_when_joining_should_record_it_once_and_nothing_on_rejoin() {
    let harness = Harness::with_group(2);
    let session = harness.register(CLIENT_A, ROOT);
    let topic_key = harness.topic_key();

    let joined = harness.join(CLIENT_A, session);
    let rejoined = harness.join(CLIENT_A, session);

    assert_eq!(
        decoded(&joined),
        [WireMetadataChange::ConsumerGroupMemberJoined(
            WireMemberJoinedBody {
                topic: topic_key,
                group_id: 0,
                member_id: 0,
                client_id: CLIENT_A,
                members_count: 1,
                partition_ids: vec![],
            }
        )]
    );
    assert_eq!(rejoined, NO_CHANGES);
}

#[test]
fn given_member_when_leaving_should_record_left_with_resulting_count() {
    let harness = Harness::with_group(2);
    let session = harness.register(CLIENT_A, ROOT);
    harness.join(CLIENT_A, session);
    let topic_key = harness.topic_key();

    let left = harness.commit(
        ROOT_CALLER,
        Operation::LeaveConsumerGroup,
        &LeaveConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
            client_id: CLIENT_A,
        },
    );

    assert_eq!(
        decoded(&left),
        [WireMetadataChange::ConsumerGroupMemberLeft(
            WireMemberLeftBody {
                topic: topic_key,
                group_id: 0,
                member_id: 0,
                client_id: CLIENT_A,
                members_count: 0,
                reason: WireMemberLeftReason::Left,
            }
        )]
    );
}

#[test]
fn given_completed_handover_when_applying_should_record_owner_matching_group_details() {
    let harness = Harness::with_group(2);
    let session = harness.register(CLIENT_A, ROOT);
    harness.join(CLIENT_A, session);
    let topic_key = harness.topic_key();

    let mut records = Vec::new();
    for transition in harness.mux.streams().consumer_group_pending_revocations() {
        records.extend(decoded(&harness.commit(
            SERVER,
            Operation::CompleteConsumerGroupRevocation,
            &CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(transition.stream_id),
                topic_id: WireIdentifier::numeric(transition.topic_id),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            },
        )));
    }

    let details = harness
        .mux
        .streams()
        .consumer_group_details(
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
        )
        .expect("group exists");
    let expected: Vec<_> = details.members[0]
        .partitions
        .iter()
        .map(|&partition_id| {
            WireMetadataChange::ConsumerGroupPartitionHandedOver(WirePartitionHandedOverBody {
                topic: topic_key,
                group_id: 0,
                partition_id,
                member_id: Some(details.members[0].id),
            })
        })
        .collect();
    assert_eq!(expected.len(), 2);
    assert_eq!(records, expected);
}

#[test]
fn given_owner_rejoining_with_new_session_when_applying_should_record_partitions_left_without_owner()
 {
    let harness = Harness::with_group(2);
    let session = harness.register(CLIENT_A, ROOT);
    harness.join(CLIENT_A, session);
    for transition in harness.mux.streams().consumer_group_pending_revocations() {
        harness.commit(
            SERVER,
            Operation::CompleteConsumerGroupRevocation,
            &CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(transition.stream_id),
                topic_id: WireIdentifier::numeric(transition.topic_id),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            },
        );
    }
    let topic_key = harness.topic_key();

    let rejoined = harness.join(CLIENT_A, session + 100);

    assert_eq!(
        decoded(&rejoined),
        [0, 1].map(|partition_id| {
            WireMetadataChange::ConsumerGroupPartitionHandedOver(WirePartitionHandedOverBody {
                topic: topic_key,
                group_id: 0,
                partition_id,
                member_id: None,
            })
        })
    );
    let details = harness
        .mux
        .streams()
        .consumer_group_details(
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
        )
        .expect("group exists");
    assert_eq!(details.members[0].partitions, [] as [u32; 0]);
}

#[test]
fn given_revocation_of_clients_in_overlapping_groups_when_permuting_slots_should_emit_identical_records()
 {
    let registered_in_order = |clients: [u128; 2]| {
        let harness = Harness::with_group(1);
        harness.commit(
            ROOT_CALLER,
            Operation::CreateConsumerGroup,
            &create_group("shipping"),
        );
        harness.commit(
            ROOT_CALLER,
            Operation::CreateUser,
            &create_user("alice", None),
        );
        for client in clients {
            harness.register(client, ALICE);
        }
        for group_id in [0, 1] {
            for client in [CLIENT_A, CLIENT_B] {
                let session = harness
                    .client_table
                    .borrow()
                    .get_epoch(client)
                    .expect("registered");
                harness.join_group(client, session, group_id);
            }
        }
        harness.commit(
            ROOT_CALLER,
            Operation::DeleteUser,
            &DeleteUserRequest {
                user_id: WireIdentifier::numeric(ALICE),
            },
        )
    };

    let first = decoded(&registered_in_order([CLIENT_A, CLIENT_B]));
    let second = decoded(&registered_in_order([CLIENT_B, CLIENT_A]));

    // Session epochs follow the registration order, nothing else may.
    let closed_clients = |records: &[WireMetadataChange]| {
        records
            .iter()
            .filter_map(|record| {
                if let WireMetadataChange::SessionClosed(body) = record {
                    Some(body.client_id)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(closed_clients(&first), [CLIENT_A, CLIENT_B]);
    assert_eq!(closed_clients(&second), [CLIENT_A, CLIENT_B]);
    assert_eq!(first[3..], second[3..]);
    assert!(matches!(first[0], WireMetadataChange::UserDeleted(_)));
    let removed: Vec<_> = first[3..]
        .iter()
        .map(|record| {
            let WireMetadataChange::ConsumerGroupMemberLeft(body) = record else {
                panic!("expected a member removal, got {record:?}");
            };
            (
                body.group_id,
                body.member_id,
                body.client_id,
                body.members_count,
                body.reason,
            )
        })
        .collect();
    assert_eq!(
        removed,
        [
            (0, 0, CLIENT_A, 0, WireMemberLeftReason::SessionEnded),
            (0, 1, CLIENT_B, 0, WireMemberLeftReason::SessionEnded),
            (1, 0, CLIENT_A, 0, WireMemberLeftReason::SessionEnded),
            (1, 1, CLIENT_B, 0, WireMemberLeftReason::SessionEnded),
        ]
    );
}
