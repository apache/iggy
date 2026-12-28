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

fn static_join(member_id: &str, instance_id: &str, protocols: &[&str]) -> JoinRequest {
    JoinRequest {
        group_instance_id: Some(instance(instance_id)),
        ..request(member_id, protocols)
    }
}

fn static_sync(member_id: &StrBytes, instance_id: &str, generation_id: i32) -> SyncRequest {
    SyncRequest {
        group_instance_id: Some(instance(instance_id)),
        ..sync_request(member_id, generation_id)
    }
}

/// Static leader `i-a` and follower `i-b`, `Stable`, each holding its own assignment.
fn stable_static_pair(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    protocols: &[&str],
    now: Instant,
) -> (StrBytes, StrBytes) {
    let follower = static_join("", "i-b", protocols);
    stable_static_pair_with(groups, config, protocols, &follower, now)
}

/// [`stable_static_pair`] with `i-b` joining by `follower_join`.
fn stable_static_pair_with(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    protocols: &[&str],
    follower_join: &JoinRequest,
    now: Instant,
) -> (StrBytes, StrBytes) {
    let leader = member_id_of(&join_step(
        groups,
        config,
        &static_join("", "i-a", protocols),
        now,
    ));
    let follower = member_id_of(&join_step(groups, config, follower_join, now));
    let _ = join_step(
        groups,
        config,
        &static_join(leader.as_str(), "i-a", protocols),
        now,
    );
    let generation = groups[&group_id()].generation_id;
    let assign = SyncRequest {
        assignments: vec![
            (leader.clone(), Bytes::from_static(b"a-blob")),
            (follower.clone(), Bytes::from_static(b"b-blob")),
        ],
        ..static_sync(&leader, "i-a", generation)
    };
    assert_eq!(
        error_of_sync(&sync_step(groups, config, &assign, now)),
        ERROR_NONE
    );
    assert_eq!(
        error_of_sync(&sync_step(
            groups,
            config,
            &static_sync(&follower, "i-b", generation),
            now
        )),
        ERROR_NONE
    );
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
    (leader, follower)
}

#[test]
fn given_a_stable_static_group_when_the_follower_returns_should_keep_its_assignment_without_a_rebalance()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;

    let returned = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
    ));

    assert_eq!(returned.error, ERROR_NONE);
    assert_ne!(returned.member_id, follower);
    assert_eq!(returned.generation_id, generation, "no generation bump");
    assert_eq!(returned.leader, leader);
    assert!(returned.members.is_empty());
    assert!(!returned.skip_assignment);
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
    let synced = sync_step(
        &mut groups,
        &config,
        &static_sync(&returned.member_id, "i-b", generation),
        now,
    );
    let Step::Respond(synced) = synced else {
        panic!("a Stable sync answers at once");
    };
    assert_eq!(synced.error, ERROR_NONE);
    assert_eq!(synced.assignment, Bytes::from_static(b"b-blob"));
}

/// A takeover of the group restores what the log holds. Unstored, the replacement would come
/// back under the old member id, and the member's next heartbeat would be fenced.
#[test]
fn given_a_stable_static_group_with_the_log_when_a_member_returns_should_store_it_first() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;

    let JoinStep::Store(snapshot, replacement) = join_or_store_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
        true,
    ) else {
        panic!("a replacement in Stable is stored before it is answered");
    };
    let stored: Vec<(&str, Option<&str>, &[u8])> = snapshot
        .members
        .iter()
        .map(|member| {
            (
                member.member_id.as_str(),
                member.group_instance_id.as_deref(),
                member.assignment.as_ref(),
            )
        })
        .collect();
    assert!(stored.contains(&(leader.as_str(), Some("i-a"), b"a-blob".as_slice())));
    let returned = stored
        .iter()
        .find(|(_, instance_id, _)| *instance_id == Some("i-b"))
        .expect("the returning member");
    assert_ne!(returned.0, follower.as_str());
    assert_eq!(returned.2, b"b-blob", "the assignment carries over");

    let answered = finish_replacement(
        &mut groups,
        &group_id(),
        replacement,
        Ok(()),
        ERROR_UNKNOWN_MEMBER_ID,
        now,
    );
    assert_eq!(answered.error, ERROR_NONE);
    assert_eq!(answered.member_id.as_str(), returned.0);
    assert_eq!(answered.generation_id, generation);
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
}

/// Kafka reverts the takeover when its record does not land.
#[test]
fn given_a_static_replacement_whose_store_fails_should_put_the_old_member_back() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let JoinStep::Store(_, replacement) = join_or_store_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
        true,
    ) else {
        panic!("a replacement in Stable is stored first");
    };

    let later = now + Duration::from_secs(1);
    let answered = finish_replacement(
        &mut groups,
        &group_id(),
        replacement,
        Err(ERROR_COORDINATOR_NOT_AVAILABLE),
        ERROR_UNKNOWN_MEMBER_ID,
        later,
    );

    assert_eq!(answered.error, ERROR_COORDINATOR_NOT_AVAILABLE);
    assert!(answered.member_id.is_empty());
    let group = &groups[&group_id()];
    assert_eq!(group.static_holder(&instance("i-b")), Some(&follower));
    assert_eq!(group.members.len(), 2);
    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation,
            &follower,
            Some(&instance("i-b")),
            later,
        ),
        ERROR_NONE,
        "the old member goes on"
    );
}

/// The leader got the new member id in its roster, so its assignment for `i-b` names that id,
/// whether or not the takeover was stored.
#[test]
fn given_a_generation_formed_during_a_takeover_store_when_the_store_ends_should_keep_the_new_id() {
    let config = config();
    for stored in [Ok(()), Err(ERROR_COORDINATOR_NOT_AVAILABLE)] {
        let mut groups = Groups::new();
        let now = Instant::now();
        let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);
        let returning = static_join("", "i-b", &["x"]);
        let JoinStep::Store(_, replacement) =
            join_or_store_step(&mut groups, &config, &returning, now, true)
        else {
            panic!("a replacement in Stable is stored first");
        };
        let closed = now + Duration::from_secs(6);
        let formed = close_window_without_follower(&mut groups, &config, &leader, now, closed);
        let new_id = formed
            .members
            .iter()
            .find(|member| member.group_instance_id == Some(instance("i-b")))
            .map(|member| member.member_id.clone())
            .expect("an absent static member stays in the roster");

        let answered = finish_replacement(
            &mut groups,
            &group_id(),
            replacement,
            stored,
            ERROR_UNKNOWN_MEMBER_ID,
            closed,
        );

        let assign = SyncRequest {
            assignments: vec![
                (leader.clone(), Bytes::from_static(b"a-2")),
                (new_id.clone(), Bytes::from_static(b"b-2")),
            ],
            ..static_sync(&leader, "i-a", formed.generation_id)
        };
        assert_eq!(
            error_of_sync(&sync_step(&mut groups, &config, &assign, closed)),
            ERROR_NONE
        );
        let member = if let Err(refusal) = stored {
            assert_eq!(answered.error, refusal);
            assert!(answered.member_id.is_empty());
            joined(join_step(&mut groups, &config, &returning, closed))
        } else {
            assert_eq!(answered.member_id, new_id);
            answered
        };
        assert_eq!(member.error, ERROR_NONE);
        assert_eq!(member.generation_id, formed.generation_id);
        let Step::Respond(synced) = sync_step(
            &mut groups,
            &config,
            &static_sync(&member.member_id, "i-b", member.generation_id),
            closed,
        ) else {
            panic!("a Stable sync answers at once");
        };
        assert_eq!(synced.assignment, Bytes::from_static(b"b-2"));
    }
}

#[test]
fn given_a_rebalance_opened_during_a_takeover_store_when_the_store_ends_should_ask_for_a_new_join()
{
    let config = config();
    for stored in [Ok(()), Err(ERROR_COORDINATOR_NOT_AVAILABLE)] {
        let mut groups = Groups::new();
        let now = Instant::now();
        let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);
        let generation = groups[&group_id()].generation_id;
        let returning = static_join("", "i-b", &["x"]);
        let JoinStep::Store(_, replacement) =
            join_or_store_step(&mut groups, &config, &returning, now, true)
        else {
            panic!("a replacement in Stable is stored first");
        };
        let parked = join_step(
            &mut groups,
            &config,
            &static_join(leader.as_str(), "i-a", &["x"]),
            now,
        );
        assert!(matches!(parked, Step::Wait { .. }));

        let answered = finish_replacement(
            &mut groups,
            &group_id(),
            replacement,
            stored,
            ERROR_UNKNOWN_MEMBER_ID,
            now,
        );

        assert_eq!(
            answered.error,
            stored.err().unwrap_or(ERROR_UNKNOWN_MEMBER_ID)
        );
        assert!(answered.member_id.is_empty());
        let rejoined = joined(join_step(&mut groups, &config, &returning, now));
        assert_eq!(rejoined.error, ERROR_NONE);
        assert_eq!(
            rejoined.generation_id,
            generation + 1,
            "the leader waited for the static member in the open rebalance"
        );
    }
}

#[test]
fn given_a_static_replacement_taken_over_again_during_its_store_should_be_fenced() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = stable_static_pair(&mut groups, &config, &["x"], now);
    let returning = static_join("", "i-b", &["x"]);
    let JoinStep::Store(_, first) = join_or_store_step(&mut groups, &config, &returning, now, true)
    else {
        panic!("a replacement in Stable is stored first");
    };
    let JoinStep::Store(_, _second) =
        join_or_store_step(&mut groups, &config, &returning, now, true)
    else {
        panic!("so is the next one");
    };

    let answered = finish_replacement(
        &mut groups,
        &group_id(),
        first,
        Ok(()),
        ERROR_UNKNOWN_MEMBER_ID,
        now,
    );

    assert_eq!(answered.error, ERROR_FENCED_INSTANCE_ID);
}

#[test]
fn given_a_stable_static_group_when_the_leader_returns_at_v9_should_skip_assignment_with_the_roster()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;

    let returned = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-a", &["x"]),
        now,
    ));

    assert_eq!(returned.error, ERROR_NONE);
    assert_eq!(returned.generation_id, generation);
    assert_eq!(returned.leader, returned.member_id);
    assert_ne!(returned.member_id, leader);
    assert!(returned.skip_assignment);
    assert_eq!(
        returned.members.len(),
        2,
        "the leader still gets the roster"
    );
    assert_eq!(
        groups[&group_id()].leader.as_ref(),
        Some(&returned.member_id)
    );
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
}

/// Below v9 there is no `skip_assignment`, so the response names the previous leader and the
/// returning leader acts as a follower instead of reassigning.
#[test]
fn given_a_stable_static_group_when_the_leader_returns_below_v9_should_name_the_previous_leader() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);

    let returned = joined(join_step(
        &mut groups,
        &config,
        &JoinRequest {
            supports_skip_assignment: false,
            ..static_join("", "i-a", &["x"])
        },
        now,
    ));

    assert_eq!(returned.error, ERROR_NONE);
    assert_eq!(returned.leader, leader);
    assert!(returned.members.is_empty());
    assert!(!returned.skip_assignment);
    assert_eq!(
        groups[&group_id()].leader.as_ref(),
        Some(&returned.member_id)
    );
}

#[test]
fn given_a_replaced_static_member_when_its_old_incarnation_calls_should_be_fenced() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, old) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let _ = join_step(&mut groups, &config, &static_join("", "i-b", &["x"]), now);
    let i_b = instance("i-b");

    assert_eq!(
        heartbeat_step(&mut groups, &group_id(), generation, &old, Some(&i_b), now),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(
        error_of_sync(&sync_step(
            &mut groups,
            &config,
            &static_sync(&old, "i-b", generation),
            now
        )),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(
        error_of(&join_step(
            &mut groups,
            &config,
            &static_join(old.as_str(), "i-b", &["x"]),
            now
        )),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(
        heartbeat_step(&mut groups, &group_id(), generation, &old, None, now),
        ERROR_UNKNOWN_MEMBER_ID,
        "without its instance id the old member id is simply gone"
    );
}

#[test]
fn given_a_parked_static_join_when_its_instance_returns_while_preparing_should_fence_the_waiter() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, old) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let leader_rejoin = join_step(
        &mut groups,
        &config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    assert!(matches!(leader_rejoin, Step::Wait { .. }));
    let parked = join_step(
        &mut groups,
        &config,
        &static_join(old.as_str(), "i-b", &["x"]),
        now,
    );
    assert!(matches!(parked, Step::Wait { .. }) || error_of_or_none(&parked) == Some(ERROR_NONE));

    let returned = join_step(&mut groups, &config, &static_join("", "i-b", &["x"]), now);
    let new_id = member_id_of(&returned);
    assert_ne!(new_id, old);
    assert_eq!(groups[&group_id()].generation_id, generation + 1);

    let resumed = joined(join_resume_step(
        &mut groups,
        &group_id(),
        &old,
        Some(&instance("i-b")),
        now,
    ));
    assert_eq!(resumed.error, ERROR_FENCED_INSTANCE_ID);
    assert_eq!(resumed.member_id, old);
}

/// The leader may already be assigning to the old member id, so the replacement opens a new
/// rebalance rather than leave the returning member out of the assignment.
#[test]
fn given_a_completing_group_when_a_static_member_returns_should_open_a_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_join("", "i-a", &["x"]),
        now,
    ));
    let follower = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
    ));
    let _ = join_step(
        &mut groups,
        &config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);

    let returned = join_step(&mut groups, &config, &static_join("", "i-b", &["x"]), now);

    assert!(matches!(returned, Step::Wait { .. }));
    assert_ne!(member_id_of(&returned), follower);
    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);
}

#[test]
fn given_a_stable_static_group_when_a_member_returns_with_a_new_protocol_choice_should_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = stable_static_pair(&mut groups, &config, &["x", "y"], now);
    assert_eq!(groups[&group_id()].protocol_name.as_deref(), Some("x"));

    let returned = join_step(&mut groups, &config, &static_join("", "i-b", &["y"]), now);

    assert!(matches!(returned, Step::Wait { .. }));
    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);
}

#[test]
fn given_a_new_static_member_when_joining_at_v4_should_be_admitted_without_member_id_required() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let step = join_step(
        &mut groups,
        &config,
        &JoinRequest {
            require_known_member_id: true,
            ..static_join("", "i-a", &["x"])
        },
        now,
    );

    assert_ne!(error_of_or_none(&step), Some(ERROR_MEMBER_ID_REQUIRED));
    let group = &groups[&group_id()];
    assert!(group.pending.is_empty());
    assert!(group.members.contains_key(&member_id_of(&step)));
}

#[test]
/// A leader rejoin while `Stable` goes through the full rejoin, which must not drop the
/// instance id a request without one leaves out.
fn given_a_static_member_when_it_rejoins_by_member_id_without_its_instance_should_stay_static() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;

    let rejoined = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);

    assert!(matches!(rejoined, Step::Wait { .. }));
    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation,
            &leader,
            Some(&instance("i-a")),
            now
        ),
        ERROR_REBALANCE_IN_PROGRESS,
        "still the holder of its instance id"
    );
}

#[test]
fn given_a_member_when_it_names_an_instance_nobody_holds_should_answer_unknown_member_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;

    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation,
            &leader,
            Some(&instance("i-z")),
            now
        ),
        ERROR_UNKNOWN_MEMBER_ID
    );
}

#[test]
fn given_a_static_member_when_its_session_expires_should_be_evicted_and_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let later = now + Duration::from_secs(8);
    let i_a = instance("i-a");
    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation,
            &leader,
            Some(&i_a),
            later
        ),
        ERROR_NONE
    );

    let expired = now + Duration::from_secs(11);
    let code = heartbeat_step(
        &mut groups,
        &group_id(),
        generation,
        &leader,
        Some(&i_a),
        expired,
    );

    assert_eq!(code, ERROR_REBALANCE_IN_PROGRESS);
    assert!(!groups[&group_id()].members.contains_key(&follower));
    assert!(
        !groups[&group_id()]
            .static_members
            .contains_key(&instance("i-b"))
    );
    let returned = join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        expired,
    );
    assert_ne!(member_id_of(&returned), follower);
    assert_eq!(holders_of(&groups, "i-b"), vec![member_id_of(&returned)]);
}

fn holders_of(groups: &Groups, instance_id: &str) -> Vec<StrBytes> {
    groups[&group_id()]
        .members
        .iter()
        .filter(|(_, member)| member.group_instance_id.as_deref() == Some(instance_id))
        .map(|(member_id, _)| member_id.clone())
        .collect()
}

/// The leader of `stable_static_pair` rejoins while `Stable`, `i-b` stays away, and the join
/// window closes. Returns the leader's answer for the new generation.
fn close_window_without_follower(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    leader: &StrBytes,
    now: Instant,
    closed: Instant,
) -> JoinResult {
    let rejoin = join_step(
        groups,
        config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    assert!(matches!(rejoin, Step::Wait { .. }));
    joined(join_resume_step(
        groups,
        &group_id(),
        leader,
        Some(&instance("i-a")),
        closed,
    ))
}

#[test]
fn given_an_absent_static_follower_when_the_join_window_closes_should_stay_in_the_roster_and_return_without_a_rebalance()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let closed = now + Duration::from_secs(6);

    let answer = close_window_without_follower(&mut groups, &config, &leader, now, closed);

    assert_eq!(answer.error, ERROR_NONE);
    assert_eq!(answer.generation_id, generation + 1);
    assert_eq!(answer.leader, leader);
    let roster: Vec<(StrBytes, Option<StrBytes>)> = answer
        .members
        .iter()
        .map(|member| (member.member_id.clone(), member.group_instance_id.clone()))
        .collect();
    assert!(roster.contains(&(follower.clone(), Some(instance("i-b")))));
    assert_eq!(roster.len(), 2);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::CompletingRebalance);
    assert!(group.members[&follower].join_response.is_none());
    assert_eq!(holders_of(&groups, "i-b"), vec![follower.clone()]);

    let assign = SyncRequest {
        assignments: vec![
            (leader.clone(), Bytes::from_static(b"a-2")),
            (follower.clone(), Bytes::from_static(b"b-2")),
        ],
        ..static_sync(&leader, "i-a", generation + 1)
    };
    assert_eq!(
        error_of_sync(&sync_step(&mut groups, &config, &assign, closed)),
        ERROR_NONE
    );
    let returned = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        closed,
    ));

    assert_eq!(returned.error, ERROR_NONE);
    assert_ne!(returned.member_id, follower);
    assert_eq!(returned.generation_id, generation + 1);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::Stable);
    assert_eq!(group.generation_id, generation + 1);
    let synced = sync_step(
        &mut groups,
        &config,
        &static_sync(&returned.member_id, "i-b", generation + 1),
        closed,
    );
    let Step::Respond(synced) = synced else {
        panic!("a Stable sync answers at once");
    };
    assert_eq!(synced.assignment, Bytes::from_static(b"b-2"));
}

/// Closing the window must not refresh the absent member's session: it would otherwise
/// outlive its last heartbeat by a whole session for every rebalance it misses.
#[test]
fn given_an_absent_static_follower_when_it_never_returns_should_be_evicted_at_its_session_deadline()
{
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let closed = now + Duration::from_secs(6);
    let _ = close_window_without_follower(&mut groups, &config, &leader, now, closed);
    let i_a = instance("i-a");

    let before = now + Duration::from_millis(9_500);
    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation + 1,
            &leader,
            Some(&i_a),
            before
        ),
        ERROR_NONE
    );
    assert!(groups[&group_id()].members.contains_key(&follower));

    let after = now + Duration::from_millis(10_500);
    assert_eq!(
        heartbeat_step(
            &mut groups,
            &group_id(),
            generation + 1,
            &leader,
            Some(&i_a),
            after
        ),
        ERROR_REBALANCE_IN_PROGRESS
    );
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&follower));
    assert!(!group.static_members.contains_key(&instance("i-b")));
}

/// `stable_static_pair` whose follower's session outlasts the sync deadline, so only the
/// sync sweep can remove it. The leader rejoins, the window closes without `i-b`, and the
/// leader syncs. Returns the leader, the follower and when the window closed.
fn leader_synced_without_follower(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    now: Instant,
) -> (StrBytes, StrBytes, Instant) {
    let long_session = JoinRequest {
        session_timeout: Duration::from_secs(60),
        ..static_join("", "i-b", &["x"])
    };
    let (leader, follower) = stable_static_pair_with(groups, config, &["x"], &long_session, now);
    let closed = now + Duration::from_secs(6);
    let answer = close_window_without_follower(groups, config, &leader, now, closed);
    let assign = SyncRequest {
        assignments: vec![
            (leader.clone(), Bytes::from_static(b"a-2")),
            (follower.clone(), Bytes::from_static(b"b-2")),
        ],
        ..static_sync(&leader, "i-a", answer.generation_id)
    };
    assert_eq!(
        error_of_sync(&sync_step(groups, config, &assign, closed)),
        ERROR_NONE
    );
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::Stable);
    assert!(group.members.contains_key(&follower));
    (leader, follower, closed)
}

fn leader_heartbeat(groups: &mut Groups, leader: &StrBytes, now: Instant) -> i16 {
    let generation = groups[&group_id()].generation_id;
    heartbeat_step(
        groups,
        &group_id(),
        generation,
        leader,
        Some(&instance("i-a")),
        now,
    )
}

#[test]
fn given_an_absent_static_follower_when_the_leader_syncs_and_the_sync_deadline_passes_should_remove_it_and_rebalance()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower, closed) = leader_synced_without_follower(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;

    assert_eq!(
        leader_heartbeat(&mut groups, &leader, closed + Duration::from_secs(4)),
        ERROR_NONE
    );
    assert!(groups[&group_id()].members.contains_key(&follower));

    let code = leader_heartbeat(&mut groups, &leader, closed + Duration::from_secs(6));

    assert_eq!(code, ERROR_REBALANCE_IN_PROGRESS);
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&follower));
    assert!(!group.static_members.contains_key(&instance("i-b")));
    assert_eq!(group.phase, Phase::PreparingRebalance);
    assert_eq!(group.generation_id, generation);
}

#[test]
fn given_a_follower_that_syncs_after_the_leader_when_the_sync_deadline_passes_should_keep_it() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let rejoin = join_step(
        &mut groups,
        &config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    assert!(matches!(rejoin, Step::Wait { .. }));
    let follower_answer = joined(join_step(
        &mut groups,
        &config,
        &static_join(follower.as_str(), "i-b", &["x"]),
        now,
    ));
    let generation = follower_answer.generation_id;
    let _ = joined(join_resume_step(
        &mut groups,
        &group_id(),
        &leader,
        Some(&instance("i-a")),
        now,
    ));
    let assign = SyncRequest {
        assignments: vec![
            (leader.clone(), Bytes::from_static(b"a-2")),
            (follower.clone(), Bytes::from_static(b"b-2")),
        ],
        ..static_sync(&leader, "i-a", generation)
    };
    let synced_at = now + Duration::from_secs(1);
    assert_eq!(
        error_of_sync(&sync_step(&mut groups, &config, &assign, synced_at)),
        ERROR_NONE
    );

    let late = sync_step(
        &mut groups,
        &config,
        &static_sync(&follower, "i-b", generation),
        now + Duration::from_secs(2),
    );

    let Step::Respond(late) = late else {
        panic!("a Stable sync answers at once");
    };
    assert_eq!(late.assignment, Bytes::from_static(b"b-2"));
    assert_eq!(
        leader_heartbeat(&mut groups, &leader, now + Duration::from_secs(6)),
        ERROR_NONE
    );
    let group = &groups[&group_id()];
    assert!(group.members.contains_key(&follower));
    assert_eq!(group.phase, Phase::Stable);
    assert_eq!(group.generation_id, generation);
}

#[test]
fn given_a_static_member_replaced_while_stable_when_the_sync_deadline_passes_should_keep_it() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower, closed) = leader_synced_without_follower(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;

    let returned = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        closed + Duration::from_secs(1),
    ));
    assert_eq!(returned.error, ERROR_NONE);
    assert_eq!(returned.generation_id, generation);

    assert_eq!(
        leader_heartbeat(&mut groups, &leader, closed + Duration::from_secs(6)),
        ERROR_NONE
    );
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&follower));
    assert!(group.members.contains_key(&returned.member_id));
    assert_eq!(group.phase, Phase::Stable);
    assert_eq!(group.generation_id, generation);
}

#[test]
fn given_a_follower_parked_in_sync_when_the_leader_answers_it_should_survive_the_sync_deadline() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let _ = join_step(
        &mut groups,
        &config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    let generation = joined(join_step(
        &mut groups,
        &config,
        &static_join(follower.as_str(), "i-b", &["x"]),
        now,
    ))
    .generation_id;
    let _ = joined(join_resume_step(
        &mut groups,
        &group_id(),
        &leader,
        Some(&instance("i-a")),
        now,
    ));
    let parked = sync_step(
        &mut groups,
        &config,
        &static_sync(&follower, "i-b", generation),
        now + Duration::from_secs(1),
    );
    assert!(matches!(parked, Step::Wait { .. }));
    let assign = SyncRequest {
        assignments: vec![
            (leader.clone(), Bytes::from_static(b"a-2")),
            (follower.clone(), Bytes::from_static(b"b-2")),
        ],
        ..static_sync(&leader, "i-a", generation)
    };
    let synced_at = now + Duration::from_secs(2);
    assert_eq!(
        error_of_sync(&sync_step(&mut groups, &config, &assign, synced_at)),
        ERROR_NONE
    );
    let Step::Respond(answered) = sync_resume_step(
        &mut groups,
        &group_id(),
        &follower,
        Some(&instance("i-b")),
        generation,
        synced_at,
    ) else {
        panic!("the leader's sync answers the parked follower");
    };
    assert_eq!(answered.assignment, Bytes::from_static(b"b-2"));
    assert!(groups[&group_id()].sync_deadline.is_none());

    assert_eq!(
        leader_heartbeat(&mut groups, &leader, now + Duration::from_secs(6)),
        ERROR_NONE
    );
    let group = &groups[&group_id()];
    assert!(group.members.contains_key(&follower));
    assert_eq!(group.phase, Phase::Stable);
}

/// Kafka answers the waiting `SyncGroup` of a replaced member with this code, a leader's too.
#[test]
fn given_a_static_leader_replaced_during_its_store_when_the_store_ends_should_be_fenced() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let leader = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-a", &["x"]),
        now,
    ));
    let sync = static_sync(&leader.member_id, "i-a", leader.generation_id);
    let SyncStep::Store(_, _waiting) = sync_or_store_step(&mut groups, &config, &sync, now, true)
    else {
        panic!("the leader's sync is stored first");
    };
    let returned = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-a", &["x"]),
        now,
    ));
    assert_eq!(returned.generation_id, leader.generation_id + 1);

    let answered = finish_store(&mut groups, &sync, Ok(()), ERROR_UNKNOWN_MEMBER_ID, now);

    assert_eq!(answered.error, ERROR_FENCED_INSTANCE_ID);
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);
}

/// `stable_static_pair` with `i-b` replaced once.
fn replaced_follower(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    now: Instant,
) -> (StrBytes, StrBytes, StrBytes) {
    let (leader, old) = stable_static_pair(groups, config, &["x"], now);
    let new = member_id_of(&join_step(
        groups,
        config,
        &static_join("", "i-b", &["x"]),
        now,
    ));
    assert_eq!(
        groups[&group_id()].static_holder(&instance("i-b")),
        Some(&new)
    );
    (leader, old, new)
}

#[test]
fn given_a_replaced_instance_when_its_holder_expires_should_drop_the_instance_entry() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _, new) = replaced_follower(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let _ = heartbeat_step(
        &mut groups,
        &group_id(),
        generation,
        &leader,
        None,
        now + Duration::from_secs(9),
    );

    let _ = heartbeat_step(
        &mut groups,
        &group_id(),
        generation,
        &leader,
        None,
        now + Duration::from_secs(11),
    );

    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&new));
    assert!(!group.static_members.contains_key(&instance("i-b")));
}

#[test]
fn given_a_replaced_instance_when_its_holder_leaves_should_drop_the_instance_entry() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, _, new) = replaced_follower(&mut groups, &config, now);

    let result = leave(&mut groups, &[(new.as_str(), Some("i-b"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert!(
        !groups[&group_id()]
            .static_members
            .contains_key(&instance("i-b"))
    );
}

#[test]
fn given_a_replaced_instance_when_its_holder_misses_the_sync_deadline_should_drop_the_instance_entry()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let leader = joined(join_step(
        &mut groups,
        &config,
        &static_join("", "i-a", &["x"]),
        now,
    ))
    .member_id;
    assert_eq!(
        groups[&group_id()].static_holder(&instance("i-a")),
        Some(&leader)
    );
    let rejoin = join_step(
        &mut groups,
        &config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    assert!(matches!(rejoin, Step::Wait { .. }));
    let _ = joined(join_step(
        &mut groups,
        &config,
        &static_join(follower.as_str(), "i-b", &["x"]),
        now,
    ));
    let generation = groups[&group_id()].generation_id;
    let parked = sync_step(
        &mut groups,
        &config,
        &static_sync(&follower, "i-b", generation),
        now,
    );
    assert!(matches!(parked, Step::Wait { .. }));

    let _ = sync_resume_step(
        &mut groups,
        &group_id(),
        &follower,
        Some(&instance("i-b")),
        generation,
        now + Duration::from_secs(6),
    );

    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&leader));
    assert!(group.members.contains_key(&follower));
    assert!(!group.static_members.contains_key(&instance("i-a")));
}

/// Kafka throws on this; admitting it would give the instance a second holder.
#[test]
fn given_a_pending_member_id_when_it_rejoins_naming_a_held_instance_should_be_rejected() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, follower) = stable_static_pair(&mut groups, &config, &["x"], now);
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    assert!(groups[&group_id()].pending.contains_key(&pending));

    let step = join_step(
        &mut groups,
        &config,
        &JoinRequest {
            require_known_member_id: true,
            ..static_join(pending.as_str(), "i-b", &["x"])
        },
        now,
    );

    assert_eq!(error_of(&step), ERROR_UNKNOWN_MEMBER_ID);
    let group = &groups[&group_id()];
    assert!(!group.pending.contains_key(&pending));
    assert!(!group.members.contains_key(&pending));
    assert_eq!(holders_of(&groups, "i-b"), vec![follower.clone()]);
    assert_eq!(
        groups[&group_id()].static_holder(&instance("i-b")),
        Some(&follower)
    );
}

/// Static `i-a` leading and `i-b` parked in `SyncGroup`, `CompletingRebalance`.
fn follower_parked_in_sync(
    groups: &mut Groups,
    config: &GroupCoordinatorConfig,
    now: Instant,
) -> (StrBytes, i32) {
    let leader = member_id_of(&join_step(
        groups,
        config,
        &static_join("", "i-a", &["x"]),
        now,
    ));
    let follower = member_id_of(&join_step(
        groups,
        config,
        &static_join("", "i-b", &["x"]),
        now,
    ));
    let _ = join_step(
        groups,
        config,
        &static_join(leader.as_str(), "i-a", &["x"]),
        now,
    );
    let generation = groups[&group_id()].generation_id;
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);
    let parked = sync_step(
        groups,
        config,
        &static_sync(&follower, "i-b", generation),
        now,
    );
    assert!(matches!(parked, Step::Wait { .. }));
    (follower, generation)
}

#[test]
fn given_a_parked_sync_when_its_instance_is_replaced_should_answer_fenced_instance_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (old, generation) = follower_parked_in_sync(&mut groups, &config, now);

    let _ = join_step(&mut groups, &config, &static_join("", "i-b", &["x"]), now);
    let resumed = sync_resume_step(
        &mut groups,
        &group_id(),
        &old,
        Some(&instance("i-b")),
        generation,
        now,
    );

    assert_eq!(error_of_sync(&resumed), ERROR_FENCED_INSTANCE_ID);
}

/// The first incarnation's waiter may not relock until two replacements later.
#[test]
fn given_a_parked_sync_when_its_instance_is_replaced_twice_should_still_answer_fenced_instance_id()
{
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (first, generation) = follower_parked_in_sync(&mut groups, &config, now);

    let second = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
    ));
    let third = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_join("", "i-b", &["x"]),
        now,
    ));

    assert_ne!(second, third);
    assert_eq!(
        error_of_sync(&sync_resume_step(
            &mut groups,
            &group_id(),
            &first,
            Some(&instance("i-b")),
            generation,
            now
        )),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(
        error_of(&join_resume_step(
            &mut groups,
            &group_id(),
            &second,
            Some(&instance("i-b")),
            now
        )),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(holders_of(&groups, "i-b"), vec![third]);
}

/// Nothing is kept per replaced id, so no number of replacements wears the fence off.
#[test]
fn given_a_parked_sync_when_its_instance_is_replaced_many_times_should_still_answer_fenced_instance_id()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (first, generation) = follower_parked_in_sync(&mut groups, &config, now);

    let mut holder = first.clone();
    for _ in 0..16 {
        holder = member_id_of(&join_step(
            &mut groups,
            &config,
            &static_join("", "i-b", &["x"]),
            now,
        ));
    }

    assert_eq!(
        error_of_sync(&sync_resume_step(
            &mut groups,
            &group_id(),
            &first,
            Some(&instance("i-b")),
            generation,
            now
        )),
        ERROR_FENCED_INSTANCE_ID
    );
    assert_eq!(holders_of(&groups, "i-b"), vec![holder]);
}
