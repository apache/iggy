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

use kafka_protocol::messages::describe_groups_response::DescribedGroup;

use super::*;
use crate::protocol::handlers::describe_groups::{described_group, encode_response, missing_group};

/// Repeating an id must not build a second snapshot. A frame of 0 bytes answers that one
/// group with an error and leaves it in the map.
#[test]
fn given_a_repeated_group_id_when_describing_should_tick_and_snapshot_it_once() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = join_step(&mut groups, &config, &request("", &["range"]), now);
    let id = group_id();

    let described = describe_groups(&mut groups, &[id.clone(), id.clone()], 0, usize::MAX, now);
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].as_ref().unwrap().error, ERROR_NONE);

    let refused = describe_groups(&mut groups, std::slice::from_ref(&id), 0, 0, now);
    assert_eq!(
        refused[0].as_ref().unwrap().error,
        ERROR_UNKNOWN_SERVER_ERROR
    );
    assert!(
        groups.contains_key(&id),
        "a per-group size error must not drop the group"
    );
}

/// The frame check has to match what `DescribeGroups` actually encodes, header included.
/// Fields, the client id among them, are past the compact-varint boundary, and the member has
/// an instance id, which v4+ writes and v0-v3 does not.
#[test]
fn given_a_described_group_when_pricing_the_frame_should_match_the_encoder() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let joined = join_wide(&mut groups, &config, now);
    let id = group_id();
    let missing = StrBytes::from_static_str("missing");
    assert_priced(&mut groups, &id, &missing, usize::MAX, now);

    let synced = sync_step(
        &mut groups,
        &config,
        &SyncRequest {
            group_instance_id: None,
            group_id: id.clone(),
            generation_id: joined.generation_id,
            member_id: joined.member_id.clone(),
            protocol_type: None,
            protocol_name: None,
            assignments: vec![(joined.member_id, Bytes::from(vec![b'a'; 130]))],
        },
        now,
    );
    assert_eq!(error_of_sync(&synced), ERROR_NONE);
    assert_eq!(groups[&id].phase, Phase::Stable);
    assert_priced(&mut groups, &id, &missing, usize::MAX, now);
}

/// Each answer to a missing id on its own, so neither hides behind the other in the maximum.
/// The id is past the compact varint boundary.
#[test]
fn given_a_missing_group_when_pricing_each_answer_should_match_the_encoder() {
    let group_id = StrBytes::from_string("m".repeat(200));
    for version in 0..=6 {
        let header = kafka_response_header_len(API_KEY_DESCRIBE_GROUPS, version);
        let fixed = describe_fixed_len(version, 1);
        let encoded = |group: DescribedGroup| {
            header
                + encode_response(version, vec![group])
                    .expect("described group encodes")
                    .len()
        };
        assert_eq!(
            fixed + dead_described_len(version, &group_id),
            encoded(missing_group(version, &group_id)),
            "version {version} dead"
        );
        assert_eq!(
            fixed + offsets_only_described_len(version, &group_id),
            encoded(offsets_only_group(version, &group_id)),
            "version {version} offsets only"
        );
    }
}

/// One stable group that does not fit on its own is summarized. The member stays, without
/// the blobs that made it too big.
#[test]
fn given_a_stable_group_one_byte_over_the_frame_when_describing_should_summarize() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    stabilize(&mut groups, &config, now, GROUP, &vec![b'x'; 400]);
    let id = group_id();
    let full = describe_frame_len(0, &groups, std::slice::from_ref(&id), usize::MAX);

    let described = describe_groups(&mut groups, std::slice::from_ref(&id), 0, full - 1, now);
    let group = described[0].as_ref().unwrap();
    assert_eq!(group.error, ERROR_NONE);
    assert_eq!(group.state, GROUP_STATE_STABLE);
    assert!(group.protocol_name.is_none());
    assert_eq!(group.members.len(), 1);
    assert!(group.members[0].metadata.is_empty());
    assert!(group.members[0].assignment.is_empty());
    assert_priced_response(0, &mut groups, &[id], full - 1, now);
}

/// The second group fits on its own and does not fit beside the first, so it is an error
/// rather than a summary. Both groups stay.
#[test]
fn given_two_groups_past_the_batch_budget_when_describing_should_error_the_second() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let blob = vec![b'x'; 200];
    stabilize(&mut groups, &config, now, "alpha", &blob);
    stabilize(&mut groups, &config, now, "beta", &blob);
    let first = StrBytes::from_static_str("alpha");
    let second = StrBytes::from_static_str("beta");
    let one = describe_frame_len(0, &groups, std::slice::from_ref(&first), usize::MAX);

    let described = describe_groups(&mut groups, &[first.clone(), second.clone()], 0, one, now);
    assert_eq!(described[0].as_ref().unwrap().error, ERROR_NONE);
    assert!(
        !described[0].as_ref().unwrap().members[0]
            .assignment
            .is_empty()
    );
    assert_eq!(
        described[1].as_ref().unwrap().error,
        ERROR_UNKNOWN_SERVER_ERROR
    );
    assert!(groups.contains_key(&first));
    assert!(groups.contains_key(&second));
    assert_priced_response(0, &mut groups, &[first, second], one, now);
}

/// A v4+ join that only reserved a member id has no joined members. Kafka calls that `Empty`.
#[test]
fn given_only_a_pending_member_when_describing_should_report_empty() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let mut request = request("", &["range"]);
    request.require_known_member_id = true;
    let step = join_step(&mut groups, &config, &request, now);
    assert_eq!(error_of(&step), ERROR_MEMBER_ID_REQUIRED);

    let listed = list_groups(&groups, now);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, GROUP_STATE_EMPTY);

    let described = describe_groups(&mut groups, &[group_id()], 6, usize::MAX, now);
    let group = described[0].as_ref().unwrap();
    assert_eq!(group.error, ERROR_NONE);
    assert_eq!(group.state, GROUP_STATE_EMPTY);
    assert!(group.members.is_empty());
    assert!(group.protocol_name.is_none());
    assert!(groups.contains_key(&group_id()));
}

/// The metrics count the groups that `ListGroups` lists, per state, and their joined members.
#[test]
fn given_groups_in_several_states_when_taking_a_census_should_count_each_state_and_member() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    stabilize(&mut groups, &config, now, "alpha", b"assignment");
    stabilize(&mut groups, &config, now, "beta", b"assignment");
    let mut pending = request("", &["range"]);
    pending.require_known_member_id = true;
    pending.group_id = StrBytes::from_static_str("gamma");
    join_step(&mut groups, &config, &pending, now);

    let census = census(&groups, now);

    assert_eq!(
        census.states,
        [
            (GROUP_STATE_EMPTY, 1),
            (GROUP_STATE_PREPARING_REBALANCE, 0),
            (GROUP_STATE_COMPLETING_REBALANCE, 0),
            (GROUP_STATE_STABLE, 2),
        ]
    );
    assert_eq!(census.members, 2, "a pending member id is no member yet");
}

/// `kafka-consumer-groups --describe --members` shows these two columns. A member that
/// rejoins through another connection is shown there.
#[test]
fn given_a_member_when_describing_should_report_the_client_of_its_last_join() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let mut request = request("", &["range"]);
    request.client_id = StrBytes::from_static_str("consumer-g-1");
    request.client_host = StrBytes::from_static_str("/192.0.2.10");
    let Step::Respond(joined) = join_step(&mut groups, &config, &request, now) else {
        panic!("an immediate join must answer");
    };
    assert_eq!(joined.error, ERROR_NONE);
    assert_eq!(
        described_client(&mut groups, now),
        ("consumer-g-1".to_owned(), "/192.0.2.10".to_owned())
    );

    request.member_id = joined.member_id;
    request.client_host = StrBytes::from_static_str("/192.0.2.11");
    join_step(&mut groups, &config, &request, now);
    assert_eq!(
        described_client(&mut groups, now),
        ("consumer-g-1".to_owned(), "/192.0.2.11".to_owned())
    );
}

/// Kafka starts a member id with the instance id of a static member, and with the client id
/// of any other.
#[test]
fn given_a_client_id_when_joining_should_start_the_member_id_with_it() {
    let config = config();
    let now = Instant::now();
    let member_id = |request: &JoinRequest| {
        let Step::Respond(joined) = join_step(&mut Groups::new(), &config, request, now) else {
            panic!("an immediate join must answer");
        };
        assert_eq!(joined.error, ERROR_NONE);
        joined.member_id.as_str().to_owned()
    };
    let mut request = request("", &["range"]);
    assert!(member_id(&request).starts_with("member-"));

    request.client_id = StrBytes::from_static_str("consumer-g-1");
    assert!(member_id(&request).starts_with("consumer-g-1-"));

    request.group_instance_id = Some(StrBytes::from_static_str("static-1"));
    assert!(member_id(&request).starts_with("static-1-"));
}

/// The client id and host of the only member of the group, as `DescribeGroups` reports them.
fn described_client(groups: &mut Groups, now: Instant) -> (String, String) {
    let described = describe_groups(groups, &[group_id()], 6, usize::MAX, now);
    let group = described[0].as_ref().unwrap();
    assert_eq!(group.members.len(), 1);
    let member = &group.members[0];
    (
        member.client_id.as_str().to_owned(),
        member.client_host.as_str().to_owned(),
    )
}

/// The topics that `add_subscription_topics` reads from `metadata`, in name order.
fn subscription_topics(metadata: &[u8]) -> Option<Vec<String>> {
    let mut topics = HashSet::new();
    add_subscription_topics(metadata, &mut topics)?;
    let mut topics: Vec<String> = topics.into_iter().collect();
    topics.sort_unstable();
    Some(topics)
}

/// Every version of the consumer protocol starts with the v0 fields, so the topics read the
/// same from each.
#[test]
fn given_a_consumer_subscription_should_read_its_topics_at_every_version() {
    for version in 0..=3 {
        assert_eq!(
            subscription_topics(&subscription(version, &["orders", "payments"])),
            Some(vec!["orders".to_owned(), "payments".to_owned()]),
            "v{version}"
        );
    }
}

#[test]
fn given_bytes_that_are_not_a_subscription_should_read_none() {
    let whole = subscription(0, &["orders"]);
    for cut in 0..whole.len() {
        assert_eq!(subscription_topics(&whole[..cut]), None, "cut at {cut}");
    }
    assert_eq!(
        subscription_topics(&[0, 0, 0x7F, 0xFF, 0xFF, 0xFF]),
        None,
        "a count that six bytes cannot hold"
    );
    assert_eq!(
        subscription_topics(&[0, 0, 0xFF, 0xFF, 0xFF, 0xFF]),
        None,
        "a null topic list"
    );
    assert_eq!(subscription_topics(b"subscription"), None);
}

/// Kafka's `checkSubscriptionVersion` refuses a negative version, and the member then counts
/// as subscribed to every topic.
#[test]
fn given_a_negative_subscription_version_should_read_none() {
    let mut negative = subscription(0, &["orders"]).to_vec();
    negative[..2].copy_from_slice(&(-1_i16).to_be_bytes());

    assert_eq!(subscription_topics(&negative), None);
}

fn assert_priced(
    groups: &mut Groups,
    id: &StrBytes,
    missing: &StrBytes,
    max_frame_size: usize,
    now: Instant,
) {
    for version in 0..=6 {
        for ids in [
            vec![id.clone()],
            vec![missing.clone()],
            vec![id.clone(), missing.clone()],
        ] {
            assert_priced_response(version, groups, &ids, max_frame_size, now);
        }
    }
}

/// A missing id is answered `Dead`, or `Empty` when it holds offsets in Iggy. One of the two
/// is larger for every id at a given version, `Empty` up to v5 and `Dead` at v6, where it
/// carries a message. So the price is the larger of the two whole responses.
fn assert_priced_response(
    version: i16,
    groups: &mut Groups,
    ids: &[StrBytes],
    max_frame_size: usize,
    now: Instant,
) {
    let priced = describe_frame_len(version, groups, ids, max_frame_size);
    let described = describe_groups(groups, ids, version, max_frame_size, now);
    let ids = dedup_first_seen(ids);
    let header = kafka_response_header_len(API_KEY_DESCRIBE_GROUPS, version);
    let dead = header + encode_described(version, &ids, &described, missing_group).len();
    let offsets_only =
        header + encode_described(version, &ids, &described, offsets_only_group).len();
    assert_eq!(
        priced,
        dead.max(offsets_only),
        "version {version} ids {} priced {priced} dead {dead} offsets only {offsets_only}",
        ids.len(),
    );
}

fn encode_described(
    version: i16,
    ids: &[StrBytes],
    described: &[Option<GroupDescription>],
    missing: fn(i16, &StrBytes) -> DescribedGroup,
) -> Bytes {
    let groups = ids
        .iter()
        .zip(described)
        .map(|(group_id, group)| {
            group.clone().map_or_else(
                || missing(version, group_id),
                |group| described_group(version, group),
            )
        })
        .collect();
    encode_response(version, groups).expect("described group encodes")
}

fn join_wide(groups: &mut Groups, config: &GroupCoordinatorConfig, now: Instant) -> JoinResult {
    let wide = "x".repeat(130);
    let mut request = request("", &["range"]);
    request.group_instance_id = Some(StrBytes::from_string(wide.clone()));
    request.client_id = StrBytes::from_string(wide.clone());
    request.client_host = StrBytes::from_static_str("/192.0.2.10");
    request.protocols = vec![(StrBytes::from_string(wide), Bytes::from(vec![b'm'; 130]))];
    let step = join_step(groups, config, &request, now);
    let Step::Respond(result) = step else {
        panic!("an immediate join must answer");
    };
    assert_eq!(result.error, ERROR_NONE);
    assert!(
        result.member_id.len() >= 127,
        "instance id plus the member suffix must cross the compact varint boundary"
    );
    result
}

fn offsets_only_group(version: i16, group_id: &StrBytes) -> DescribedGroup {
    described_group(version, GroupDescription::offsets_only(group_id.clone()))
}
