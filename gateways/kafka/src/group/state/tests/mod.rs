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

use bytes::{BufMut, BytesMut};
use kafka_protocol::messages::ConsumerProtocolSubscription;
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::protocol::Encodable;

use super::*;
use crate::protocol::handlers::describe_groups::{described_group, encode_response, missing_group};

mod commit;
mod delete_and_list;
mod describe;
mod join;
mod leave;
mod membership;
mod pricing;
mod static_members;

const GROUP: &str = "g";

fn config() -> GroupCoordinatorConfig {
    GroupCoordinatorConfig {
        initial_rebalance_delay: Duration::ZERO,
        ..GroupCoordinatorConfig::default()
    }
}

fn group_id() -> StrBytes {
    StrBytes::from_static_str(GROUP)
}

fn request_for(group: &str, member_id: &str) -> JoinRequest {
    JoinRequest {
        group_id: StrBytes::from_string(group.to_owned()),
        ..request(member_id, &["range"])
    }
}

fn request(member_id: &str, protocols: &[&str]) -> JoinRequest {
    request_with(member_id, protocols, 10, 5)
}

fn request_with(
    member_id: &str,
    protocols: &[&str],
    session_secs: u64,
    rebalance_secs: u64,
) -> JoinRequest {
    JoinRequest {
        group_id: group_id(),
        session_timeout: Duration::from_secs(session_secs),
        rebalance_timeout: Duration::from_secs(rebalance_secs),
        member_id: StrBytes::from_string(member_id.to_owned()),
        group_instance_id: None,
        client_id: StrBytes::new(),
        client_host: StrBytes::new(),
        protocol_type: StrBytes::from_static_str("consumer"),
        protocols: protocols
            .iter()
            .map(|name| {
                (
                    StrBytes::from_string((*name).to_owned()),
                    Bytes::from_static(b"m"),
                )
            })
            .collect(),
        require_known_member_id: false,
        supports_skip_assignment: true,
    }
}

fn member_id_of(step: &Step<JoinResult>) -> StrBytes {
    match step {
        Step::Respond(result) => result.member_id.clone(),
        Step::Wait { member_id, .. } => member_id.clone(),
    }
}

fn error_of_or_none(step: &Step<JoinResult>) -> Option<i16> {
    match step {
        Step::Respond(result) => Some(result.error),
        Step::Wait { .. } => None,
    }
}

fn error_of(step: &Step<JoinResult>) -> i16 {
    match step {
        Step::Respond(result) => result.error,
        Step::Wait { .. } => panic!("expected a response, not a park"),
    }
}

/// Two members whose protocol preferences disagree, at generation 2 with `first` leading.
fn two_members(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    first: &[&str],
    second: &[&str],
    now: Instant,
) -> (StrBytes, StrBytes) {
    let leader = member_id_of(&join_step(groups, config, &request("", first), now));
    let follower = member_id_of(&join_step(groups, config, &request("", second), now));
    let _ = join_step(groups, config, &request(leader.as_str(), first), now);
    (leader, follower)
}

/// A `ConsumerProtocolSubscription` as a consumer sends it: its version, then its fields.
fn subscription(version: i16, topics: &[&str]) -> Bytes {
    let mut buf = BytesMut::new();
    buf.put_i16(version);
    ConsumerProtocolSubscription::default()
        .with_topics(
            topics
                .iter()
                .map(|topic| StrBytes::from_string((*topic).to_owned()))
                .collect(),
        )
        .encode(&mut buf, version)
        .expect("a subscription encodes");
    buf.freeze()
}

fn topics(names: &[&str]) -> Subscribed {
    Subscribed::Topics(names.iter().map(|name| (*name).to_owned()).collect())
}

fn offsets_only_group(version: i16, group_id: &StrBytes) -> DescribedGroup {
    described_group(version, GroupDescription::offsets_only(group_id.clone()))
}

fn stabilize(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    now: Instant,
    group: &str,
    assignment: &[u8],
) {
    let step = join_step(groups, config, &request_for(group, ""), now);
    let Step::Respond(joined) = step else {
        panic!("an immediate join must answer");
    };
    assert_eq!(joined.error, ERROR_NONE, "{group}");
    let synced = sync_step(
        groups,
        config,
        &SyncRequest {
            group_instance_id: None,
            group_id: StrBytes::from_string(group.to_owned()),
            generation_id: joined.generation_id,
            member_id: joined.member_id.clone(),
            protocol_type: None,
            protocol_name: None,
            assignments: vec![(joined.member_id, Bytes::copy_from_slice(assignment))],
        },
        now,
    );
    assert_eq!(error_of_sync(&synced), ERROR_NONE, "{group}");
}

fn error_of_sync(step: &Step<SyncResult>) -> i16 {
    match step {
        Step::Respond(result) => result.error,
        Step::Wait { .. } => panic!("expected a sync response, not a park"),
    }
}

fn sync_request(member_id: &StrBytes, generation_id: i32) -> SyncRequest {
    SyncRequest {
        group_instance_id: None,
        group_id: group_id(),
        generation_id,
        member_id: member_id.clone(),
        protocol_type: None,
        protocol_name: None,
        assignments: Vec::new(),
    }
}

fn leave(groups: &mut Groups, identities: &[(&str, Option<&str>)], now: Instant) -> LeaveResult {
    let request = LeaveRequest {
        group_id: group_id(),
        members: identities
            .iter()
            .map(|(member_id, instance_id)| LeavingMember {
                member_id: StrBytes::from_string((*member_id).to_owned()),
                group_instance_id: instance_id.map(|id| StrBytes::from_string(id.to_owned())),
            })
            .collect(),
    };
    leave_step(groups, &request, now)
}

fn codes(result: &LeaveResult) -> Vec<i16> {
    result.members.iter().map(|member| member.error).collect()
}

fn static_request(instance_id: &str) -> JoinRequest {
    JoinRequest {
        group_instance_id: Some(StrBytes::from_string(instance_id.to_owned())),
        ..request("", &["x"])
    }
}

fn pending_request() -> JoinRequest {
    JoinRequest {
        require_known_member_id: true,
        ..request("", &["x"])
    }
}

/// `two_members` carried through the leader's `SyncGroup`, so the group is Stable.
fn stable_two_members(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    now: Instant,
) -> (StrBytes, StrBytes) {
    let (leader, follower) = two_members(groups, config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(groups, config, &sync_request(&leader, generation), now);
    let _ = sync_step(groups, config, &sync_request(&follower, generation), now);
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
    (leader, follower)
}

fn instance(id: &str) -> StrBytes {
    StrBytes::from_string(id.to_owned())
}

fn joined(step: Step<JoinResult>) -> JoinResult {
    match step {
        Step::Respond(result) => result,
        Step::Wait { .. } => panic!("expected a JoinGroup response, not a park"),
    }
}
