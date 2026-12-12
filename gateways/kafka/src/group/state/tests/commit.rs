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

fn commit(member_id: &str, generation_id: i32) -> CommitRequest {
    CommitRequest {
        group_id: group_id(),
        generation_id,
        member_id: StrBytes::from_string(member_id.to_owned()),
        group_instance_id: None,
    }
}

/// Admin tools and `assign()` consumers commit this way.
#[test]
fn given_no_group_when_committing_without_a_generation_should_accept_and_not_create_it() {
    let mut groups = Groups::new();

    let error = commit_step(&mut groups, &commit("", -1), Instant::now());

    assert_eq!(error, ERROR_NONE);
    assert!(groups.is_empty());
}

/// What every member meets after a gateway restart. `UNKNOWN_MEMBER_ID` makes it rejoin.
#[test]
fn given_no_group_when_committing_with_a_generation_should_answer_unknown_member_id() {
    let mut groups = Groups::new();

    let error = commit_step(&mut groups, &commit("m-1", 3), Instant::now());

    assert_eq!(error, ERROR_UNKNOWN_MEMBER_ID);
}

#[test]
fn given_only_pending_ids_when_committing_without_a_generation_should_accept() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = join_step(&mut groups, &config, &pending_request(), now);

    assert_eq!(commit_step(&mut groups, &commit("", -1), now), ERROR_NONE);
}

/// Without the refresh a member that only commits, and so heartbeats less, is evicted.
#[test]
fn given_a_stable_member_when_committing_should_refresh_its_session() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;

    let error = commit_step(
        &mut groups,
        &commit(follower.as_str(), generation),
        now + Duration::from_secs(9),
    );
    let heartbeat = heartbeat_step(
        &mut groups,
        &group_id(),
        generation,
        &follower,
        None,
        now + Duration::from_secs(15),
    );

    assert_eq!(error, ERROR_NONE);
    assert_ne!(heartbeat, ERROR_UNKNOWN_MEMBER_ID);
    assert!(groups[&group_id()].members.contains_key(&follower));
}

/// The consumer commits before it rejoins, while the old generation is still current.
#[test]
fn given_a_preparing_rebalance_when_a_member_commits_its_generation_should_accept() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);
    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);

    let error = commit_step(&mut groups, &commit(leader.as_str(), generation), now);

    assert_eq!(error, ERROR_NONE);
}

#[test]
fn given_a_completing_rebalance_when_a_member_commits_should_answer_rebalance_in_progress() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::CompletingRebalance);
    let generation = group.generation_id;

    let error = commit_step(&mut groups, &commit(follower.as_str(), generation), now);

    assert_eq!(error, ERROR_REBALANCE_IN_PROGRESS);
}

#[test]
fn given_a_group_with_members_when_committing_should_check_member_and_generation() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let mut check = |request: &CommitRequest| commit_step(&mut groups, request, now);

    assert_eq!(check(&commit("", -1)), ERROR_UNKNOWN_MEMBER_ID);
    assert_eq!(
        check(&commit("stranger", generation)),
        ERROR_UNKNOWN_MEMBER_ID
    );
    assert_eq!(
        check(&commit(leader.as_str(), generation - 1)),
        ERROR_ILLEGAL_GENERATION
    );
    assert_eq!(
        check(&commit(leader.as_str(), -1)),
        ERROR_ILLEGAL_GENERATION
    );
    assert_eq!(check(&commit(leader.as_str(), generation)), ERROR_NONE);
}

#[test]
fn given_a_static_member_when_committing_should_check_its_instance_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let member = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-1"),
        now,
    ));
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(
        &mut groups,
        &config,
        &sync_request(&member, generation),
        now,
    );
    let with_instance = |member_id: &str, instance_id: &str| CommitRequest {
        group_instance_id: Some(StrBytes::from_string(instance_id.to_owned())),
        ..commit(member_id, generation)
    };

    assert_eq!(
        commit_step(&mut groups, &with_instance("other", "i-1"), now),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(
        commit_step(&mut groups, &with_instance(member.as_str(), "i-2"), now),
        ERROR_UNKNOWN_MEMBER_ID
    );
    assert_eq!(
        commit_step(&mut groups, &with_instance(member.as_str(), "i-1"), now),
        ERROR_NONE
    );
}

/// Each offset call takes at most half of what is left, so calls queued back to back still
/// leave the heartbeat behind them room to land.
#[test]
fn given_a_member_near_its_session_end_the_offset_hold_should_take_half_of_what_is_left() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _follower) = stable_two_members(&mut groups, &config, now);
    let session = groups[&group_id()].members[&leader].session_timeout;
    let member = GroupMember {
        group_id: group_id(),
        member_id: leader,
    };
    let hold = Duration::from_secs(3);
    let late = now + session - Duration::from_secs(2);

    assert_eq!(offset_hold(&groups, &member, hold, now), hold);
    assert_eq!(
        offset_hold(&groups, &member, hold, late),
        Duration::from_secs(1)
    );
    assert_eq!(
        offset_hold(&groups, &member, hold, now + session),
        hold,
        "a session that has ended cannot be saved"
    );
    let gone = GroupMember {
        member_id: StrBytes::from_static_str("gone"),
        ..member
    };
    assert_eq!(offset_hold(&groups, &gone, hold, late), hold);
}

#[test]
fn given_an_invalid_group_id_when_committing_should_answer_invalid_group_id() {
    let mut groups = Groups::new();
    let mut request = commit("", -1);
    request.group_id = StrBytes::new();
    assert_eq!(
        commit_step(&mut groups, &request, Instant::now()),
        ERROR_INVALID_GROUP_ID
    );

    request.group_id = StrBytes::from_string("g".repeat(MAX_GROUP_ID_BYTES + 1));
    assert_eq!(
        commit_step(&mut groups, &request, Instant::now()),
        ERROR_INVALID_GROUP_ID
    );
}
