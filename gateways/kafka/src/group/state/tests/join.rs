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

/// The cap must bound how many groups are LIVE, not how many have ever existed. Asserting
/// that a full coordinator rejects passes with the bug present, because the bug is that the
/// slot is never given back: only admitting a later group proves reclamation happened.
#[test]
fn given_a_group_whose_members_all_expired_when_a_new_group_joins_should_reclaim_the_slot() {
    let config = GroupCoordinatorConfig {
        max_groups: 1,
        ..config()
    };
    let mut groups = Groups::new();
    let start = Instant::now();

    let first = join_step(&mut groups, &config, &request_for("dead", ""), start);
    assert!(
        matches!(first, Step::Respond(_)),
        "first group must be admitted"
    );
    assert_eq!(groups.len(), 1);

    // Every member's session lapses. Nothing names this group again, which is exactly the
    // case a per-request tick cannot see.
    let later = start + Duration::from_secs(3600);
    let second = join_step(&mut groups, &config, &request_for("fresh", ""), later);

    let Step::Respond(result) = second else {
        panic!("a join that reclaims a dead group must answer, not park");
    };
    assert_eq!(
        result.error, ERROR_NONE,
        "a group left behind by dead consumers must not hold its slot forever"
    );
    assert!(
        !groups.contains_key(&StrBytes::from_static_str("dead")),
        "the emptied group must be gone, not merely ignored"
    );
}

/// A rejection must not leave the group it created behind: that group has no member whose
/// expiry could ever release it, so it holds a `max_groups` slot permanently.
#[test]
fn given_a_rejected_join_when_it_created_the_group_should_not_leave_it_behind() {
    let config = GroupCoordinatorConfig {
        max_total_members: 0,
        ..config()
    };
    let mut groups = Groups::new();

    let outcome = join_step(
        &mut groups,
        &config,
        &request_for("ghost", ""),
        Instant::now(),
    );

    let Step::Respond(result) = outcome else {
        panic!("a capacity rejection must answer, not park");
    };
    assert_eq!(
        result.error, ERROR_COORDINATOR_NOT_AVAILABLE,
        "got error {}",
        result.error
    );
    assert!(
        groups.is_empty(),
        "a rejected join must not leave a group that nothing can ever reclaim"
    );
}

#[test]
fn given_more_protocols_than_the_cap_when_joining_should_answer_invalid_request() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let names: Vec<String> = (0..=MAX_PROTOCOLS_PER_MEMBER)
        .map(|index| format!("p{index}"))
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();

    let over_cap = join_step(&mut groups, &config, &request("", &names), now);
    assert_eq!(error_of(&over_cap), ERROR_INVALID_REQUEST);
    assert!(groups.is_empty(), "a rejected join must not create a group");

    let at_cap = join_step(
        &mut groups,
        &config,
        &request("", &names[..MAX_PROTOCOLS_PER_MEMBER]),
        now,
    );
    assert_ne!(error_of_or_none(&at_cap), Some(ERROR_INVALID_REQUEST));
}

/// A single protocol name past `MAX_LEGACY_STRING_BYTES` fits easily under the aggregate
/// `max_member_blob_bytes` cap (64 KiB), so only `legacy_strings_too_long` catches it -
/// otherwise `DescribeGroups` v0-v4 would later fail to encode this name as `protocol_data`
/// (an i16-length legacy string) and close the connection for an already-stored group.
#[test]
fn given_an_overlong_protocol_name_when_joining_should_answer_invalid_request() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let long_name = "p".repeat(MAX_LEGACY_STRING_BYTES + 1);

    let over_limit = join_step(&mut groups, &config, &request("", &[&long_name]), now);
    assert_eq!(error_of(&over_limit), ERROR_INVALID_REQUEST);
    assert!(groups.is_empty(), "a rejected join must not create a group");
}

/// A member parked on a barrier cannot heartbeat, so the session sweep must not treat its
/// silence as death. The second assertion is the one that matters: exempting parked members
/// from `next_deadline` would also make the first pass, while removing the only bound on how
/// long a park can hold a connection.
#[test]
fn given_a_parked_join_waiter_when_its_own_session_passes_should_stay_a_member() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    // Kafka's own default shape: the session is far shorter than the rebalance window.
    let _ = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 300),
        now,
    );
    let parked = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, 300),
        now,
    );
    let follower = member_id_of(&parked);

    // The follower waits for the leader to rejoin. Its session lapses while it waits.
    let woken = now + Duration::from_secs(11);
    let step = join_resume_step(&mut groups, &group_id(), &follower, None, woken);

    assert!(
        groups[&group_id()].members.contains_key(&follower),
        "a member parked on the barrier must not be evicted for not heartbeating"
    );
    assert!(
        matches!(step, Step::Wait { .. }),
        "the barrier has not completed, so the refreshed member re-parks rather than being \
         told it is unknown"
    );
    let group = &groups[&group_id()];
    assert!(
        group.wake_at(woken) <= woken + Duration::from_secs(10),
        "the park must stay bounded by the session timeout, or it pins a connection for the \
         whole rebalance window"
    );
}

/// Waiters wake together at the group's next deadline, so the first one to resume finds the
/// sessions of the others past too.
#[test]
fn given_two_parked_join_waiters_when_both_sessions_pass_should_keep_each_while_it_waits() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 300),
        now,
    );
    let waiter = request_with("", &["x"], 10, 300);
    let first_parked = join_step(&mut groups, &config, &waiter, now);
    let second_parked = join_step(&mut groups, &config, &waiter, now);
    let first = member_id_of(&first_parked);
    let second = member_id_of(&second_parked);

    let woken = now + Duration::from_secs(11);
    let resumed = join_resume_step(&mut groups, &group_id(), &first, None, woken);

    assert!(matches!(resumed, Step::Wait { .. }));
    assert!(groups[&group_id()].members.contains_key(&first));
    assert!(groups[&group_id()].members.contains_key(&second));

    drop(second_parked);
    sweep(&mut groups, woken + Duration::from_secs(11));

    assert!(groups[&group_id()].members.contains_key(&first));
    assert!(
        !groups[&group_id()].members.contains_key(&second),
        "a member whose request no longer waits owes heartbeats again"
    );
}

/// The inverse of the obvious test: the snapshot must SURVIVE a rebalance that opens before
/// its waiter collects it. Pinning the clear instead would cement the bug, because the member
/// is inside its own `JoinGroup` call and can never rejoin to get a fresh one.
#[test]
fn given_a_parked_waiter_when_a_rebalance_opens_should_keep_its_pending_answer() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);

    assert!(
        groups[&group_id()].members[&follower]
            .join_response
            .is_some(),
        "the completed join must leave the follower an answer to collect"
    );

    // The leader rejoins with changed protocols, opening a new rebalance while the follower
    // has not yet woken to take its answer.
    let _ = join_step(
        &mut groups,
        &config,
        &request(leader.as_str(), &["x", "y"]),
        now,
    );

    assert!(
        groups[&group_id()].members[&follower]
            .join_response
            .is_some(),
        "a rebalance must not revoke an answer its waiter has not collected yet"
    );
}

/// Kafka replays the generation for an unchanged leader in `CompletingRebalance` rather than
/// starting another rebalance, and hands it the roster. An empty roster would have the leader
/// assign nothing to anyone and the group consume no partitions, silently.
#[test]
fn given_a_leader_retry_while_completing_should_replay_the_generation_with_the_roster() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _follower) = two_members(&mut groups, &config, &["x"], &["x"], now);

    let generation = groups[&group_id()].generation_id;
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);

    let step = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);

    let Step::Respond(result) = step else {
        panic!("an unchanged leader retry must be answered, not parked");
    };
    assert_eq!(result.error, ERROR_NONE);
    assert_eq!(
        result.generation_id, generation,
        "an unchanged leader retry replays its generation rather than opening a new one"
    );
    assert_eq!(
        result.members.len(),
        2,
        "the leader runs the assignor, so its replay must carry the roster"
    );
}

/// A follower replaying a stable generation gets the current answer, not a member reset.
#[test]
fn given_a_follower_rejoin_while_stable_should_return_the_current_generation() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;

    let step = join_step(
        &mut groups,
        &config,
        &request(follower.as_str(), &["x"]),
        now,
    );

    let Step::Respond(result) = step else {
        panic!("an unchanged follower rejoin must be answered, not parked");
    };
    assert_eq!(result.error, ERROR_NONE);
    assert_eq!(result.generation_id, generation);
    assert_eq!(result.leader, leader);
    assert!(
        result.members.is_empty(),
        "a follower runs no assignor and must not receive the roster"
    );
}

/// Two calls can be in flight for one member id and only one snapshot is minted, so the
/// loser finds nothing. Once the barrier has closed there is nothing left to wait for, and
/// re-parking would be permanent: the resume refreshes the session, so nothing would ever
/// reap it, and it would hold a connection, a permit and a member slot until the process
/// died. Its group could never empty, so reclamation could not free it either.
#[test]
fn given_a_waiter_with_no_answer_when_the_barrier_has_closed_should_be_answered_not_parked() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(
        &mut groups,
        &config,
        &sync_request(&leader, generation),
        now,
    );
    assert_eq!(groups[&group_id()].phase, Phase::Stable);

    // The follower collects its answer, which is destructive.
    let first = join_resume_step(&mut groups, &group_id(), &follower, None, now);
    assert!(matches!(first, Step::Respond(_)));

    // A second in-flight call for the same member now finds no snapshot at all.
    let stranded = join_resume_step(&mut groups, &group_id(), &follower, None, now);

    assert!(
        matches!(stranded, Step::Respond(_)),
        "a waiter with no barrier to wait on must be answered; parking it again is permanent"
    );
}

/// A client derives `rebalance_timeout` from `max.poll.interval.ms`, which no broker
/// range-checks and which slow-processing deployments raise well past any gateway ceiling.
/// Rejecting is fatal on the Java client and an endless rejoin on librdkafka, so the value is
/// clamped instead: the member is admitted and only what it contributes to a deadline is
/// bounded.
#[test]
fn given_a_rebalance_timeout_beyond_the_ceiling_when_joining_should_be_clamped_not_rejected() {
    let config = config();
    let mut groups = Groups::new();
    let beyond = config.max_rebalance_timeout.as_secs() * 3;

    let step = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, beyond),
        Instant::now(),
    );

    let member_id = member_id_of(&step);
    assert_ne!(
        error_of_or_none(&step),
        Some(ERROR_INVALID_SESSION_TIMEOUT),
        "a long max.poll.interval.ms is a legal tuning every real broker accepts"
    );
    assert_eq!(
        groups[&group_id()].members[&member_id].rebalance_timeout,
        config.max_rebalance_timeout,
        "the value must be bounded for deadline purposes even though the join succeeds"
    );
}

/// `protocol_type` is echoed on every list row. 255 is the cap; one byte over must not be
/// stored, and 255 itself still joins.
#[test]
fn given_a_protocol_type_past_255_bytes_when_joining_should_reject_it() {
    let config = config();
    let mut groups = Groups::new();
    let mut request = request("", &["range"]);
    request.protocol_type = StrBytes::from_string("p".repeat(MAX_PROTOCOL_TYPE_BYTES + 1));

    let rejected = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(error_of(&rejected), ERROR_INVALID_REQUEST);
    assert!(
        groups.is_empty(),
        "an overlong protocol_type must not be stored"
    );

    request.protocol_type = StrBytes::from_string("p".repeat(MAX_PROTOCOL_TYPE_BYTES));
    let admitted = join_step(&mut Groups::new(), &config, &request, Instant::now());
    assert_ne!(error_of(&admitted), ERROR_INVALID_REQUEST);
}

/// `protocol_type` is retained on the group, so it has to count toward `max_member_blob_bytes`.
/// The metadata below fits that cap on its own.
#[test]
fn given_a_protocol_type_that_overflows_the_retention_cap_when_joining_should_reject_it() {
    let config = GroupCoordinatorConfig {
        max_member_blob_bytes: 16,
        ..config()
    };
    let mut groups = Groups::new();
    let mut request = request("", &["range"]);
    request.protocol_type = StrBytes::from_static_str("consumer");
    request.protocols = vec![(StrBytes::from_static_str("range"), Bytes::from(vec![1; 10]))];

    let step = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(error_of(&step), ERROR_INVALID_REQUEST);
    assert!(groups.is_empty());
}

/// The generated member id is `{group_instance_id}-{uuid}`. The suffix has to be inside the
/// same legacy-string cap, or `DescribeGroups` v0-v4 cannot encode `member_id`.
#[test]
fn given_an_instance_id_that_leaves_no_room_for_the_member_suffix_when_joining_should_reject_it() {
    let config = config();
    let mut groups = Groups::new();
    let prefix_len = MAX_LEGACY_STRING_BYTES - MEMBER_ID_SUFFIX_BYTES;
    let mut request = request("", &["range"]);
    request.group_instance_id = Some(StrBytes::from_string("i".repeat(prefix_len + 1)));

    let rejected = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(error_of(&rejected), ERROR_INVALID_REQUEST);
    assert!(groups.is_empty());

    request.group_instance_id = Some(StrBytes::from_string("i".repeat(prefix_len)));
    let admitted = join_step(&mut Groups::new(), &config, &request, Instant::now());
    assert_ne!(error_of_or_none(&admitted), Some(ERROR_INVALID_REQUEST));
    assert_eq!(member_id_of(&admitted).len(), MAX_LEGACY_STRING_BYTES);
}

/// A client-supplied member id is not generated, so its own length is the cap. An instance
/// id that already has a member id is capped on its own, without reserving the suffix.
#[test]
fn given_a_member_id_past_the_legacy_string_cap_when_joining_should_reject_it() {
    let config = config();
    let mut groups = Groups::new();
    let request = request(&"m".repeat(MAX_LEGACY_STRING_BYTES + 1), &["range"]);

    let step = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(error_of(&step), ERROR_INVALID_REQUEST);
    assert!(groups.is_empty());
}

#[test]
fn given_a_known_member_id_and_a_max_legacy_instance_id_when_joining_should_not_reserve_the_suffix()
{
    let config = config();
    let mut groups = Groups::new();
    let mut request = request("known-member", &["range"]);
    request.group_instance_id = Some(StrBytes::from_string("i".repeat(MAX_LEGACY_STRING_BYTES)));

    let step = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(error_of(&step), ERROR_UNKNOWN_MEMBER_ID);
}
