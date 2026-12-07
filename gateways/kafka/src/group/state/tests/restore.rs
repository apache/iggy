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

/// A stored group of `consumer` members that chose `range`, each `(member id, metadata,
/// assignment)`.
fn snapshot(members: &[(&str, &[u8], &[u8])]) -> GroupSnapshot {
    GroupSnapshot {
        generation_id: 3,
        protocol_type: "consumer".to_string(),
        protocol_name: Some("range".to_string()),
        leader: members
            .first()
            .map(|(member_id, _, _)| (*member_id).to_string()),
        members: members
            .iter()
            .map(|(member_id, metadata, assignment)| MemberSnapshot {
                member_id: (*member_id).to_string(),
                group_instance_id: None,
                client_id: String::new(),
                client_host: String::new(),
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 5_000,
                metadata: Bytes::copy_from_slice(metadata),
                assignment: Bytes::copy_from_slice(assignment),
            })
            .collect(),
    }
}

/// The caps apply when a member joins, so a group stored by a gateway with higher caps comes back
/// whole. Each cap it is over here is named, since its next rebalance refuses its members. Each
/// member counts 8 bytes of `consumer`, 5 of `range` and 12 of metadata against the member cap,
/// and 8 bytes of member id and the 12 of metadata against the roster cap.
#[test]
fn given_a_group_over_a_cap_of_this_gateway_when_restoring_should_keep_it_and_name_the_cap() {
    let stored = snapshot(&[
        ("member-a", b"subscription", &[0; 26]),
        ("member-b", b"subscription", b""),
    ]);
    let cases = [
        (
            GroupCoordinatorConfig {
                max_members_per_group: 1,
                ..config()
            },
            "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
        ),
        (
            GroupCoordinatorConfig {
                max_member_blob_bytes: 25,
                ..config()
            },
            "IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES",
        ),
        (
            GroupCoordinatorConfig {
                max_group_roster_bytes: 39,
                ..config()
            },
            "IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES",
        ),
    ];
    for (caps, variable) in cases {
        let mut groups = Groups::new();
        restore_groups(
            &mut groups,
            &caps,
            &[(GROUP.to_string(), stored.clone())],
            Instant::now(),
        );
        let group = groups.get(&group_id()).expect("restored past the cap");
        assert_eq!(group.members.len(), 2, "{variable}");
        assert_eq!(group.caps_exceeded(&caps), [variable]);
    }

    let at_the_caps = GroupCoordinatorConfig {
        max_members_per_group: 2,
        max_member_blob_bytes: 26,
        max_group_roster_bytes: 40,
        ..config()
    };
    let mut groups = Groups::new();
    restore_groups(
        &mut groups,
        &at_the_caps,
        &[(GROUP.to_string(), stored)],
        Instant::now(),
    );
    let group = groups.get(&group_id()).expect("restored");
    assert_eq!(group.caps_exceeded(&at_the_caps), [] as [&str; 0]);
}

/// Restored groups can take a gateway over its group and member caps. Both are named, and a new
/// group then gets the retriable `COORDINATOR_NOT_AVAILABLE` until enough groups leave.
#[test]
fn given_more_groups_than_the_caps_when_restoring_should_keep_them_and_refuse_a_new_group() {
    let caps = GroupCoordinatorConfig {
        max_groups: 1,
        max_total_members: 1,
        ..config()
    };
    let now = Instant::now();
    let snapshots: Vec<(String, GroupSnapshot)> = ["g1", "g2"]
        .iter()
        .map(|group| (group.to_string(), snapshot(&[("member", b"m", b"")])))
        .collect();
    let mut groups = Groups::new();

    restore_groups(&mut groups, &caps, &snapshots, now);

    assert_eq!(groups.len(), 2);
    assert_eq!(
        capacity_exceeded(&groups, &caps),
        ["IGGY_KAFKA_MAX_GROUPS", "IGGY_KAFKA_MAX_TOTAL_MEMBERS"]
    );
    let new_group = join_step(&mut groups, &caps, &request_for("g3", ""), now);
    assert_eq!(error_of(&new_group), ERROR_COORDINATOR_NOT_AVAILABLE);
}
