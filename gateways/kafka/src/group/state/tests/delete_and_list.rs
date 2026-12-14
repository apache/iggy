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

/// Kafka's `ClassicGroup.validateDeleteGroup`: only a group without joined members goes.
#[test]
fn given_each_kind_of_group_when_deleting_it_should_remove_only_a_group_without_members() {
    let config = config();
    let now = Instant::now();
    let mut groups = Groups::new();
    assert_eq!(
        group_removal(&mut groups, &group_id(), now),
        GroupRemoval::Absent
    );

    let _ = join_step(&mut groups, &config, &request("", &["range"]), now);
    assert_eq!(
        group_removal(&mut groups, &group_id(), now),
        GroupRemoval::Live
    );
    remove_empty(&mut groups, &group_id(), now);
    assert!(groups.contains_key(&group_id()));

    let mut groups = Groups::new();
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    assert_eq!(
        group_removal(&mut groups, &group_id(), now),
        GroupRemoval::Empty
    );
    assert!(
        groups.contains_key(&group_id()),
        "the check removes nothing"
    );
    remove_empty(&mut groups, &group_id(), now);
    assert!(groups.is_empty());
    let rejoin = JoinRequest {
        require_known_member_id: true,
        ..request(pending.as_str(), &["x"])
    };
    assert_eq!(
        error_of(&join_step(&mut groups, &config, &rejoin, now)),
        ERROR_UNKNOWN_MEMBER_ID,
        "the id of a deleted group no longer joins, so the client starts over"
    );
}

/// Kafka's `ClassicGroup.validateOffsetDelete` and `isSubscribedToTopic`.
#[test]
fn given_each_kind_of_group_when_deleting_offsets_should_answer_as_kafka() {
    let config = config();
    let now = Instant::now();
    let mut groups = Groups::new();
    assert_eq!(
        offset_deletion(&mut groups, &group_id(), now),
        OffsetDeletion::Absent
    );

    let step = join_step(&mut groups, &config, &pending_request(), now);
    assert_eq!(error_of(&step), ERROR_MEMBER_ID_REQUIRED);
    assert_eq!(
        offset_deletion(&mut groups, &group_id(), now),
        OffsetDeletion::Allowed(topics(&[])),
        "only an id that waits to join: Empty, so nothing is subscribed"
    );

    let mut groups = Groups::new();
    let mut member = request("", &["range"]);
    member.protocols = vec![(
        StrBytes::from_static_str("range"),
        subscription(3, &["orders", "payments"]),
    )];
    let _ = join_step(&mut groups, &config, &member, now);
    assert_eq!(
        offset_deletion(&mut groups, &group_id(), now),
        OffsetDeletion::Allowed(topics(&["orders", "payments"]))
    );

    let mut groups = Groups::new();
    let _ = join_step(&mut groups, &config, &request("", &["range"]), now);
    assert_eq!(
        offset_deletion(&mut groups, &group_id(), now),
        OffsetDeletion::Allowed(Subscribed::All),
        "metadata that is not a subscription subscribes to every topic"
    );

    let mut groups = Groups::new();
    let connect = JoinRequest {
        protocol_type: StrBytes::from_static_str("connect"),
        ..request("", &["sessioned"])
    };
    let _ = join_step(&mut groups, &config, &connect, now);
    assert_eq!(
        offset_deletion(&mut groups, &group_id(), now),
        OffsetDeletion::Refused
    );
}

/// List skips a fully expired group and does not tick it. Describe then ticks and the group
/// is gone, which the handler reports as `Dead`.
#[test]
fn given_expired_sessions_when_listing_should_skip_without_ticking() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    stabilize(&mut groups, &config, now, GROUP, b"assign");
    let id = group_id();
    assert_eq!(list_groups(&groups, now).len(), 1);

    let later = now + Duration::from_secs(11);
    assert!(list_groups(&groups, later).is_empty());
    assert_eq!(groups[&id].phase, Phase::Stable);
    assert!(!groups[&id].members.is_empty());

    let described = describe_groups(&mut groups, std::slice::from_ref(&id), 6, usize::MAX, later);
    assert!(described[0].is_none());
    assert!(!groups.contains_key(&id));
}
