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

/// The generation must hold: a bumped one turns the survivor's heartbeat into
/// `ILLEGAL_GENERATION`, which a Java client handles as lost partitions instead of a rejoin.
#[test]
fn given_a_member_leaving_a_stable_group_should_open_a_rebalance_without_bumping_the_generation() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;

    let result = leave(&mut groups, &[(follower.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::PreparingRebalance);
    assert_eq!(group.generation_id, generation);
    assert!(!group.members.contains_key(&follower));
    assert_eq!(
        heartbeat_step(&mut groups, &group_id(), generation, &leader, None, now),
        ERROR_REBALANCE_IN_PROGRESS
    );
}

/// Asserted with no time advance: `reclaim_expired` would free the slot later anyway, so
/// only an immediate check proves the leave removed the group itself.
#[test]
fn given_the_last_member_leaving_should_remove_the_group_immediately() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let member = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(&mut groups, &[(member.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert!(!groups.contains_key(&group_id()));
}

#[test]
fn given_a_leave_for_an_unknown_group_should_not_create_it() {
    let mut groups = Groups::new();

    let result = leave(
        &mut groups,
        &[("ghost", None), ("", Some("instance"))],
        Instant::now(),
    );

    assert_eq!(result.error, ERROR_NONE);
    assert_eq!(
        codes(&result),
        vec![ERROR_UNKNOWN_MEMBER_ID, ERROR_UNKNOWN_MEMBER_ID]
    );
    assert!(groups.is_empty());
}

/// Checked straight after `leave_step`: a woken waiter's own tick would also complete the
/// join, so only this proves the leave did.
#[test]
fn given_the_last_straggler_leaving_a_preparing_group_should_complete_the_join() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let rejoin = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);
    assert!(matches!(rejoin, Step::Wait { .. }));

    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);

    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::CompletingRebalance);
    assert_eq!(group.generation_id, generation + 1);
    let answer = group.members[&leader]
        .join_response
        .as_ref()
        .expect("the completed join must leave the leader its answer");
    let roster: Vec<&StrBytes> = answer.members.iter().map(|m| &m.member_id).collect();
    assert_eq!(roster, vec![&leader]);
}

/// Without the rebalance the survivor becomes leader of a generation whose roster it never
/// received, and its `SyncGroup` would fan out an empty assignment.
#[test]
fn given_the_leader_leaving_while_completing_should_open_a_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);

    let _ = leave(&mut groups, &[(leader.as_str(), None)], now);

    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::PreparingRebalance);
    assert_eq!(group.leader.as_ref(), Some(&follower));
    let Step::Respond(sync) = sync_step(
        &mut groups,
        &config,
        &sync_request(&follower, generation),
        now,
    ) else {
        panic!("a sync during a rebalance is answered, not parked");
    };
    assert_eq!(sync.error, ERROR_REBALANCE_IN_PROGRESS);
}

#[test]
fn given_a_leave_while_stable_should_size_the_join_window_from_the_remaining_members() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let survivor = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 5),
        now,
    ));
    let leaver = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 300),
        now,
    ));
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(survivor.as_str(), &["x"], 600, 5),
        now,
    );
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(
        &mut groups,
        &config,
        &sync_request(&survivor, generation),
        now,
    );
    assert_eq!(groups[&group_id()].phase, Phase::Stable);

    let _ = leave(&mut groups, &[(leaver.as_str(), None)], now);

    assert_eq!(
        groups[&group_id()].join_deadline,
        Some(now + Duration::from_secs(5)),
        "the leaver's own rebalance timeout must not stretch the survivors' join window"
    );
}

/// A pending id never joined, so dropping it must not disturb a Stable group.
#[test]
fn given_a_pending_member_leaving_a_stable_group_should_not_open_a_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    assert!(groups[&group_id()].pending.contains_key(&pending));

    let result = leave(&mut groups, &[(pending.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::Stable);
    assert_eq!(group.generation_id, generation);
    assert!(group.pending.is_empty());
}

#[test]
fn given_a_pending_member_leaving_a_preparing_group_should_unblock_the_join() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    let _ = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);
    let _ = join_step(
        &mut groups,
        &config,
        &request(follower.as_str(), &["x"]),
        now,
    );
    assert_eq!(
        groups[&group_id()].phase,
        Phase::PreparingRebalance,
        "the outstanding pending id must be what holds the barrier open"
    );

    let result = leave(&mut groups, &[(pending.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert_eq!(group.phase, Phase::CompletingRebalance);
    assert_eq!(group.generation_id, generation + 1);
}

#[test]
fn given_a_leave_by_instance_id_without_a_member_id_should_remove_that_static_member() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let static_member = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let dynamic = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(&mut groups, &[("", Some("i-a"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&static_member));
    assert!(group.members.contains_key(&dynamic));
}

/// The admin `removeMembersFromConsumerGroup` path: removing a holder must open a rebalance
/// and wake the survivors, or the group stays Stable with the removed member's partitions
/// assigned to nobody.
#[test]
fn given_a_stable_group_when_a_holder_leaves_by_instance_id_alone_should_open_a_rebalance_and_wake_waiters()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let generation = groups[&group_id()].generation_id;
    let group = groups.get_mut(&group_id()).expect("the stable group");
    let mut member = group.members.remove(&follower).expect("the follower");
    member.group_instance_id = Some(StrBytes::from_static_str("i-f"));
    group.insert_member(follower.clone(), member);
    let mut changed = group.subscribe();
    changed.mark_unchanged();

    let result = leave(&mut groups, &[("", Some("i-f"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert!(
        changed.has_changed().expect("the group is still live"),
        "survivor waiters must be woken"
    );
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&follower));
    assert_eq!(group.phase, Phase::PreparingRebalance);
    assert_eq!(
        heartbeat_step(&mut groups, &group_id(), generation, &leader, None, now),
        ERROR_REBALANCE_IN_PROGRESS
    );
}

/// What Java `CloseOptions.LEAVE_GROUP` and Kafka Streams send: the member's own pair. It is
/// the holder, so it must leave cleanly rather than be fenced.
#[test]
fn given_a_static_member_when_it_leaves_with_its_own_member_and_instance_id_should_leave() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let static_member = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let dynamic = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(&mut groups, &[(static_member.as_str(), Some("i-a"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&static_member));
    assert!(group.members.contains_key(&dynamic));
}

/// The returning static member replaces its old incarnation, so the instance-only leave
/// takes the one holder and a repeat in the same request finds nobody left holding the id.
#[test]
fn given_a_replaced_static_member_when_one_request_leaves_its_instance_id_twice_should_answer_the_repeat_unknown_member_id()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let first = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let second = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    assert_ne!(first, second);
    assert!(!groups[&group_id()].members.contains_key(&first));

    let result = leave(&mut groups, &[("", Some("i-a")), ("", Some("i-a"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE, ERROR_UNKNOWN_MEMBER_ID]);
    assert!(!groups.contains_key(&group_id()));
}

/// A rebalance with no members would complete at once, clear `pending` and drop the group,
/// so the pending client's rejoin would be refused. Session expiry in `tick` holds the same
/// guard.
#[test]
fn given_a_pending_member_when_the_last_real_member_leaves_should_still_admit_the_pending_rejoin() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let member = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(
        &mut groups,
        &config,
        &sync_request(&member, generation),
        now,
    );
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    assert!(groups[&group_id()].pending.contains_key(&pending));

    let result = leave(&mut groups, &[(member.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert!(groups[&group_id()].pending.contains_key(&pending));
    let Step::Respond(rejoined) = join_step(
        &mut groups,
        &config,
        &request(pending.as_str(), &["x"]),
        now,
    ) else {
        panic!("the pending rejoin must be answered, not parked");
    };
    assert_eq!(rejoined.error, ERROR_NONE);
    assert!(groups[&group_id()].members.contains_key(&pending));
}

/// Kafka keeps pending join members across the round that empties the group, so a pending
/// client that rejoins after the old join window would have closed must still be admitted.
#[test]
fn given_a_pending_member_when_the_last_member_leaves_mid_rebalance_should_admit_the_rejoin_after_the_join_window()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);
    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));

    let result = leave(&mut groups, &[(leader.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let later = now + Duration::from_secs(6);
    let Step::Respond(rejoined) = join_step(
        &mut groups,
        &config,
        &request(pending.as_str(), &["x"]),
        later,
    ) else {
        panic!("the pending rejoin must be answered, not parked");
    };
    assert_eq!(rejoined.error, ERROR_NONE);
    assert!(groups[&group_id()].members.contains_key(&pending));
}

/// The leave ticks the group before removing anyone, so a window already past its deadline
/// closes first and drops the member that never rejoined. Its own leave then finds it gone.
#[test]
fn given_a_pending_member_when_the_last_member_leaves_after_the_join_window_should_admit_the_rejoin()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, follower) = stable_two_members(&mut groups, &config, now);
    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);
    let join_deadline = groups[&group_id()]
        .join_deadline
        .expect("the leave must open a join window");
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));

    let result = leave(&mut groups, &[(leader.as_str(), None)], join_deadline);

    assert_eq!(codes(&result), vec![ERROR_UNKNOWN_MEMBER_ID]);
    assert!(groups[&group_id()].pending.contains_key(&pending));
    let Step::Respond(rejoined) = join_step(
        &mut groups,
        &config,
        &request(pending.as_str(), &["x"]),
        join_deadline,
    ) else {
        panic!("the pending rejoin must be answered, not parked");
    };
    assert_eq!(rejoined.error, ERROR_NONE);
    assert!(groups[&group_id()].members.contains_key(&pending));
}

/// Same wipe through session expiry: the tick evicts the last member and closes the overdue
/// window in one pass.
#[test]
fn given_a_pending_member_when_the_last_member_expires_after_the_join_window_should_keep_the_pending_id()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_, follower) = stable_two_members(&mut groups, &config, now);
    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);
    let pending = member_id_of(&join_step(
        &mut groups,
        &config,
        &JoinRequest {
            session_timeout: Duration::from_secs(60),
            ..pending_request()
        },
        now,
    ));
    let later = now + Duration::from_secs(11);

    assert!(tick_group(&mut groups, &group_id(), later));
    assert!(groups[&group_id()].members.is_empty());
    assert!(groups[&group_id()].pending.contains_key(&pending));
}

/// A client can lose the answer that hands it an id, and then it never claims the id. The next
/// member waits for that id as long as a rebalance takes, not until the session of the id ends.
#[test]
fn given_an_unclaimed_id_in_a_group_without_members_when_one_joins_should_wait_one_rebalance_timeout()
 {
    let config = config();
    for last_member_leaves in [true, false] {
        let mut groups = Groups::new();
        let start = Instant::now();
        let (leader, follower) = stable_two_members(&mut groups, &config, start);
        let _ = leave(&mut groups, &[(follower.as_str(), None)], start);
        let unclaimed = member_id_of(&join_step(
            &mut groups,
            &config,
            &JoinRequest {
                session_timeout: Duration::from_secs(600),
                ..pending_request()
            },
            start,
        ));
        let now = if last_member_leaves {
            let _ = leave(&mut groups, &[(leader.as_str(), None)], start);
            start
        } else {
            let expired = start + Duration::from_secs(11);
            assert!(tick_group(&mut groups, &group_id(), expired));
            expired
        };
        let group = &groups[&group_id()];
        assert!(group.members.is_empty());
        assert!(group.pending.contains_key(&unclaimed));

        let parked = join_step(&mut groups, &config, &request_with("", &["x"], 10, 20), now);
        assert!(matches!(parked, Step::Wait { .. }));
        let joiner = member_id_of(&parked);
        let before = join_resume_step(
            &mut groups,
            &group_id(),
            &joiner,
            None,
            now + Duration::from_secs(19),
        );
        assert!(
            matches!(before, Step::Wait { .. }),
            "the id can still come back"
        );

        let answered = join_resume_step(
            &mut groups,
            &group_id(),
            &joiner,
            None,
            now + Duration::from_secs(20),
        );

        assert_eq!(error_of(&answered), ERROR_NONE);
        assert!(groups[&group_id()].pending.is_empty());
    }
}

#[test]
fn given_a_stable_group_when_only_a_pending_member_leaves_should_wake_waiters() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _ = stable_two_members(&mut groups, &config, now);
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    let mut changed = groups[&group_id()].subscribe();
    changed.mark_unchanged();

    let result = leave(&mut groups, &[(pending.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert!(changed.has_changed().expect("the group is still live"));
    assert_eq!(groups[&group_id()].phase, Phase::Stable);
}

#[test]
fn given_a_leave_whose_member_id_does_not_hold_the_instance_id_should_be_fenced() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let holder = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let other = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-b"),
        now,
    ));

    let result = leave(&mut groups, &[(other.as_str(), Some("i-a"))], now);

    assert_eq!(codes(&result), vec![ERROR_FENCED_INSTANCE_ID]);
    let group = &groups[&group_id()];
    assert!(group.members.contains_key(&holder));
    assert!(group.members.contains_key(&other));
}

#[test]
fn given_a_leave_by_an_instance_id_nobody_holds_should_return_unknown_member_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let dynamic = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(&mut groups, &[(dynamic.as_str(), Some("i-z"))], now);

    assert_eq!(codes(&result), vec![ERROR_UNKNOWN_MEMBER_ID]);
    assert!(groups[&group_id()].members.contains_key(&dynamic));
}

/// The Java client's `CloseOptions.LEAVE_GROUP` sends a static member's id with no instance id.
#[test]
fn given_a_static_member_leaving_by_member_id_alone_should_be_removed() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let static_member = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let dynamic = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(&mut groups, &[(static_member.as_str(), None)], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    let group = &groups[&group_id()];
    assert!(!group.members.contains_key(&static_member));
    assert!(group.members.contains_key(&dynamic));
}

/// A restarted static consumer replaces its old incarnation, so a leave by instance id
/// removes the one holder and answers one entry echoing the request identity.
#[test]
fn given_a_replaced_static_member_when_left_by_instance_should_remove_only_its_holder() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let first = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let second = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let bystander = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    assert_ne!(first, second);
    assert!(!groups[&group_id()].members.contains_key(&first));

    let result = leave(&mut groups, &[("", Some("i-a"))], now);

    assert_eq!(codes(&result), vec![ERROR_NONE]);
    assert_eq!(result.members[0].member_id.as_str(), "");
    assert_eq!(
        result.members[0].group_instance_id.as_deref(),
        Some("i-a"),
        "the answer echoes the request identity, not the holder it resolved to"
    );
    let remaining: Vec<&StrBytes> = groups[&group_id()].members.keys().collect();
    assert_eq!(remaining, vec![&bystander]);
}

#[test]
fn given_a_static_member_left_by_member_id_when_the_same_request_leaves_its_instance_should_answer_unknown_member_id()
 {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let static_member = member_id_of(&join_step(
        &mut groups,
        &config,
        &static_request("i-a"),
        now,
    ));
    let _dynamic = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));

    let result = leave(
        &mut groups,
        &[(static_member.as_str(), None), ("", Some("i-a"))],
        now,
    );

    assert_eq!(codes(&result), vec![ERROR_NONE, ERROR_UNKNOWN_MEMBER_ID]);
}

#[test]
fn given_a_member_left_when_its_old_join_waiter_resumes_should_answer_unknown_member_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = stable_two_members(&mut groups, &config, now);
    let parked = join_step(
        &mut groups,
        &config,
        &request(follower.as_str(), &["x", "y"]),
        now,
    );
    assert!(matches!(parked, Step::Wait { .. }));

    let _ = leave(&mut groups, &[(follower.as_str(), None)], now);
    let resumed = join_resume_step(&mut groups, &group_id(), &follower, None, now);

    assert_eq!(error_of(&resumed), ERROR_UNKNOWN_MEMBER_ID);
    assert!(!groups[&group_id()].members.contains_key(&follower));
}

#[test]
fn given_a_member_that_left_when_a_new_member_joins_a_full_group_should_admit_it() {
    let config = GroupCoordinatorConfig {
        max_members_per_group: 1,
        ..config()
    };
    let mut groups = Groups::new();
    let now = Instant::now();
    let member = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let _ = leave(&mut groups, &[(member.as_str(), None)], now);
    assert_eq!(
        error_of(&join_step(&mut groups, &config, &request("", &["x"]), now)),
        ERROR_NONE,
        "a member that left must give its slot back"
    );

    let mut groups = Groups::new();
    let pending = member_id_of(&join_step(&mut groups, &config, &pending_request(), now));
    assert_eq!(
        error_of(&join_step(&mut groups, &config, &request("", &["x"]), now)),
        ERROR_GROUP_MAX_SIZE_REACHED,
        "the pending id must be what fills the group"
    );
    let _ = leave(&mut groups, &[(pending.as_str(), None)], now);
    assert_eq!(
        error_of(&join_step(&mut groups, &config, &request("", &["x"]), now)),
        ERROR_NONE,
        "a pending id that left must give its slot back"
    );
}

#[test]
fn given_a_leave_while_completing_should_keep_uncollected_answers_of_the_rest() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let leader = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let second = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let third = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let _ = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);
    assert!(groups[&group_id()].members[&second].join_response.is_some());

    let _ = leave(&mut groups, &[(third.as_str(), None)], now);

    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);
    assert!(
        groups[&group_id()].members[&second].join_response.is_some(),
        "a leave must not revoke an answer another member's waiter has not collected"
    );
}

#[test]
fn given_a_duplicate_identity_in_one_leave_should_answer_the_second_unknown_member_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = stable_two_members(&mut groups, &config, now);

    let result = leave(
        &mut groups,
        &[(follower.as_str(), None), (follower.as_str(), None)],
        now,
    );

    assert_eq!(codes(&result), vec![ERROR_NONE, ERROR_UNKNOWN_MEMBER_ID]);
}

#[test]
fn given_an_empty_group_id_when_leaving_should_return_invalid_group_id() {
    let mut groups = Groups::new();
    let request = LeaveRequest {
        group_id: StrBytes::new(),
        members: vec![LeavingMember {
            member_id: StrBytes::from_static_str("m"),
            group_instance_id: None,
        }],
    };

    let result = leave_step(&mut groups, &request, Instant::now());

    assert_eq!(result.error, ERROR_INVALID_GROUP_ID);
    assert!(result.members.is_empty());
}
