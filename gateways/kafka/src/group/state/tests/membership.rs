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

/// The cap has to measure everything a member retains. Protocol names are kept alongside the
/// metadata, so counting metadata alone lets a request declare almost none while pinning
/// megabytes, which is what `max_member_blob_bytes` exists to prevent.
#[test]
fn given_long_protocol_names_when_joining_should_count_against_the_retention_cap() {
    let config = config();
    let mut groups = Groups::new();
    let long_name = "n".repeat(config.max_member_blob_bytes + 1);
    let request = JoinRequest {
        protocols: vec![(
            StrBytes::from_string(long_name),
            Bytes::from_static(b"tiny"),
        )],
        ..request("", &["x"])
    };

    let step = join_step(&mut groups, &config, &request, Instant::now());

    assert_eq!(
        error_of(&step),
        ERROR_INVALID_REQUEST,
        "a name is retained just like metadata, so it has to be counted like metadata"
    );
}

/// What a member keeps must be its own allocation. `StrBytes` and `Bytes` are refcounted
/// views into the request frame, so retaining them verbatim keeps the entire frame alive for
/// the member's lifetime, however little of it the caps actually measured.
#[test]
fn given_a_join_when_a_member_is_retained_should_not_hold_the_request_buffer() {
    let config = config();
    let mut groups = Groups::new();
    let frame = Bytes::from(vec![7u8; 4096]);
    let metadata = frame.slice(0..8);
    let request = JoinRequest {
        protocols: vec![(StrBytes::from_static_str("x"), metadata)],
        ..request("", &["x"])
    };

    let step = join_step(&mut groups, &config, &request, Instant::now());
    let member_id = member_id_of(&step);
    let retained = &groups[&group_id()].members[&member_id].protocols[0].1;

    assert_eq!(
        retained.as_ref(),
        &[7u8; 8],
        "the bytes themselves must survive"
    );
    assert!(
        !std::ptr::eq(retained.as_ptr(), frame.as_ptr()),
        "a retained member must own its bytes, not pin the frame they arrived in"
    );
}

/// Map keys are retained exactly like member payloads, and a pending id comes back as the
/// client's copy of the one it was handed.
#[test]
fn given_a_join_when_a_group_and_member_are_created_should_not_key_them_by_the_request_buffer() {
    let config = config();
    let mut groups = Groups::new();
    let frame = Bytes::from_static(b"g consumer");
    let first = JoinRequest {
        group_id: StrBytes::from_utf8(frame.slice(0..1)).unwrap(),
        protocol_type: StrBytes::from_utf8(frame.slice(2..10)).unwrap(),
        require_known_member_id: true,
        ..request("", &["x"])
    };
    let issued = member_id_of(&join_step(&mut groups, &config, &first, Instant::now()));

    let echoed_frame = Bytes::from(issued.as_bytes().to_vec());
    let rejoin = JoinRequest {
        member_id: StrBytes::from_utf8(echoed_frame.clone()).unwrap(),
        ..first
    };
    let _ = join_step(&mut groups, &config, &rejoin, Instant::now());

    let within = |buffer: &Bytes, ptr: *const u8| buffer.as_ptr_range().contains(&ptr);
    let (group_key, group) = groups.iter().next().unwrap();
    let (member_key, _) = group.members.iter().next().unwrap();
    assert!(
        !within(&frame, group_key.as_ptr()),
        "group id pins the frame"
    );
    assert!(
        !within(&frame, group.protocol_type.as_ptr()),
        "protocol type pins the frame"
    );
    assert!(
        !within(&echoed_frame, member_key.as_ptr()),
        "an admitted pending id pins the frame it was echoed in"
    );
}

/// Each member fits `max_member_blob_bytes` on its own, so only a group-level bound stops
/// the leader's roster outgrowing the frame size.
#[test]
fn given_a_full_roster_when_another_member_joins_should_reject_it_as_group_full() {
    let metadata = Bytes::from(vec![0u8; 100]);
    let with_metadata = |member_id: &str| JoinRequest {
        protocols: vec![(StrBytes::from_static_str("x"), metadata.clone())],
        ..request(member_id, &["x"])
    };
    let first = with_metadata("");
    let config = GroupCoordinatorConfig {
        max_group_roster_bytes: 150 + 100,
        ..config()
    };
    let mut groups = Groups::new();
    let now = Instant::now();

    let admitted = join_step(&mut groups, &config, &first, now);
    assert!(matches!(admitted, Step::Respond(ref result) if result.error == ERROR_NONE));
    let rejected = join_step(&mut groups, &config, &with_metadata(""), now);

    let Step::Respond(result) = rejected else {
        panic!("a capacity rejection must answer, not park");
    };
    assert_eq!(result.error, ERROR_GROUP_MAX_SIZE_REACHED);
    assert_eq!(groups[&group_id()].members.len(), 1);
}

#[test]
fn given_an_oversized_roster_entry_when_it_creates_the_group_should_not_leave_it_behind() {
    let config = GroupCoordinatorConfig {
        max_group_roster_bytes: 1,
        ..config()
    };
    let mut groups = Groups::new();

    let outcome = join_step(&mut groups, &config, &request("", &["x"]), Instant::now());

    let Step::Respond(result) = outcome else {
        panic!("a capacity rejection must answer, not park");
    };
    assert_eq!(result.error, ERROR_GROUP_MAX_SIZE_REACHED);
    assert!(groups.is_empty());
}

/// The park bound has to be asserted on what the waiter is actually told, because that is
/// what the coordinator sleeps on. Asserting `wake_at()` alone leaves every park site free to
/// return any deadline it likes.
#[test]
fn given_a_parked_waiter_should_be_told_a_wake_time_within_its_session() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let _leader = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, 300),
        now,
    );
    let step = join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, 300),
        now,
    );

    let Step::Wait { wake_at, .. } = step else {
        panic!("the second joiner waits on the barrier");
    };
    assert!(
        wake_at <= now + Duration::from_secs(10),
        "the wake time handed to the coordinator must stay inside the session timeout"
    );
}

/// The stranded-waiter answer has to be usable. Telling it `UNKNOWN_MEMBER_ID`, or handing it
/// generation -1, sends a live consumer into a reset or an `ILLEGAL_GENERATION` on its next
/// `SyncGroup`.
#[test]
fn given_a_stranded_waiter_when_answered_should_receive_a_usable_generation() {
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

    let _collected = join_resume_step(&mut groups, &group_id(), &follower, None, now);
    let stranded = join_resume_step(&mut groups, &group_id(), &follower, None, now);

    let Step::Respond(result) = stranded else {
        panic!("a waiter with no barrier to wait on must be answered");
    };
    assert_eq!(result.error, ERROR_NONE);
    assert_eq!(
        result.generation_id, generation,
        "must name a live generation"
    );
    assert_eq!(
        result.leader, leader,
        "the client needs to know who assigns"
    );
    assert_eq!(
        result.member_id, follower,
        "must answer the member that asked"
    );
    assert!(
        result.protocol_name.is_some(),
        "the client checks the protocol"
    );
}

/// A stranded waiter in `CompletingRebalance` must be answered too. Re-parking it there leaves
/// it for the sync-deadline sweep, which evicts it as unsynced: it loses its slot instead of
/// receiving its generation.
#[test]
fn given_a_stranded_waiter_while_completing_should_be_answered_not_reparked() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    assert_eq!(groups[&group_id()].phase, Phase::CompletingRebalance);

    let _collected = join_resume_step(&mut groups, &group_id(), &follower, None, now);
    let stranded = join_resume_step(&mut groups, &group_id(), &follower, None, now);

    assert!(
        matches!(stranded, Step::Respond(_)),
        "the barrier has closed, so there is nothing left to wait for in this phase either"
    );
}

/// A rejected join must not remove a group that was already there with live members.
#[test]
fn given_an_incompatible_join_when_the_group_exists_should_leave_it_intact() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _follower) = two_members(&mut groups, &config, &["x"], &["x"], now);

    let step = join_step(&mut groups, &config, &request("", &["z"]), now);

    assert_eq!(error_of(&step), ERROR_INCONSISTENT_GROUP_PROTOCOL);
    assert!(
        groups[&group_id()].members.contains_key(&leader),
        "rejecting a newcomer must not delete the group its members are using"
    );
}

/// A follower that changes its subscription must open a rebalance; replaying the generation
/// would discard the new subscription until some unrelated member triggered one.
#[test]
fn given_a_follower_changing_protocols_while_stable_should_open_a_rebalance() {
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

    let _ = join_step(
        &mut groups,
        &config,
        &request(follower.as_str(), &["x", "y"]),
        now,
    );

    assert_eq!(
        groups[&group_id()].phase,
        Phase::PreparingRebalance,
        "a changed subscription must reach the assignor, which needs a new generation"
    );
}

/// The member cap counts across every group, so a dead group holding member slots wedges it
/// exactly as a dead group wedges the group cap. Pinning one reclaim site does not pin both.
#[test]
fn given_a_dead_group_holding_member_slots_when_a_new_group_joins_should_reclaim_them() {
    let config = GroupCoordinatorConfig {
        max_total_members: 1,
        max_groups: 10,
        ..config()
    };
    let mut groups = Groups::new();
    let start = Instant::now();
    assert!(matches!(
        join_step(&mut groups, &config, &request_for("dead", ""), start),
        Step::Respond(_)
    ));

    let later = start + Duration::from_secs(3600);
    let Step::Respond(result) = join_step(&mut groups, &config, &request_for("fresh", ""), later)
    else {
        panic!("a join that reclaims a dead group must answer, not park");
    };
    assert_eq!(
        result.error, ERROR_NONE,
        "the total-member cap must count live members, not ones no request will ever tick"
    );
    assert!(!groups.contains_key(&StrBytes::from_static_str("dead")));
}

/// The sync barrier has the same problem the join barrier had: a member parked inside
/// `SyncGroup` cannot heartbeat, and Kafka's defaults put the session well inside the
/// rebalance window.
#[test]
fn given_a_parked_sync_waiter_when_its_own_session_passes_should_stay_a_member() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 300),
        now,
    ));
    let follower = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, 300),
        now,
    ));
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(leader.as_str(), &["x"], 600, 300),
        now,
    );
    let generation = groups[&group_id()].generation_id;

    let parked = sync_step(
        &mut groups,
        &config,
        &sync_request(&follower, generation),
        now,
    );
    let Step::Wait { wake_at, .. } = parked else {
        panic!("a follower waits for the leader's assignment");
    };
    assert!(
        wake_at <= now + Duration::from_secs(10),
        "the wake time handed to the coordinator must stay inside the session timeout"
    );

    let woken = now + Duration::from_secs(11);
    let step = sync_resume_step(&mut groups, &group_id(), &follower, None, generation, woken);

    assert!(
        groups[&group_id()].members.contains_key(&follower),
        "a member parked inside SyncGroup cannot heartbeat and must not be evicted for it"
    );
    let Step::Wait { wake_at, .. } = step else {
        panic!("the assignment has not arrived, so the follower waits again");
    };
    assert!(
        wake_at <= woken + Duration::from_secs(10),
        "a resumed park must also stay inside the session timeout"
    );
}

/// As for the join barrier: the first follower to resume must not evict the other one, which
/// would open a rebalance and lose the generation for every member.
#[test]
fn given_two_parked_sync_waiters_when_both_sessions_pass_should_give_both_their_assignments() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 300),
        now,
    ));
    let waiter = request_with("", &["x"], 10, 300);
    let first = member_id_of(&join_step(&mut groups, &config, &waiter, now));
    let second = member_id_of(&join_step(&mut groups, &config, &waiter, now));
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(leader.as_str(), &["x"], 600, 300),
        now,
    );
    let generation = groups[&group_id()].generation_id;
    let _first_parked = sync_step(&mut groups, &config, &sync_request(&first, generation), now);
    let _second_parked = sync_step(
        &mut groups,
        &config,
        &sync_request(&second, generation),
        now,
    );

    let woken = now + Duration::from_secs(11);
    let resumed = sync_resume_step(&mut groups, &group_id(), &first, None, generation, woken);
    assert!(matches!(resumed, Step::Wait { .. }));
    assert!(groups[&group_id()].members.contains_key(&second));

    let assign = SyncRequest {
        assignments: vec![
            (first.clone(), Bytes::from_static(b"first")),
            (second.clone(), Bytes::from_static(b"second")),
        ],
        ..sync_request(&leader, generation)
    };
    assert_eq!(
        error_of_sync(&sync_step(&mut groups, &config, &assign, woken)),
        ERROR_NONE
    );
    for (member_id, assignment) in [
        (first, Bytes::from_static(b"first")),
        (second, Bytes::from_static(b"second")),
    ] {
        let Step::Respond(answered) = sync_resume_step(
            &mut groups,
            &group_id(),
            &member_id,
            None,
            generation,
            woken,
        ) else {
            panic!("the leader's sync answers each parked follower");
        };
        assert_eq!(answered.error, ERROR_NONE);
        assert_eq!(answered.assignment, assignment);
    }
}

/// The leader's sync completes the generation for everyone. A follower that is still parked gets
/// its part of it, also when another request opens the next rebalance before the follower wakes.
#[test]
fn given_a_completed_generation_when_a_rebalance_opens_first_should_answer_the_parked_follower() {
    #[derive(Debug)]
    enum Opener {
        Join,
        Leave,
        SessionEnd,
    }
    let config = config();
    for opener in [Opener::Join, Opener::Leave, Opener::SessionEnd] {
        let mut groups = Groups::new();
        let now = Instant::now();
        let leader = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
        let follower = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
        let other = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
        let _ = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);
        let generation = groups[&group_id()].generation_id;
        let _parked = sync_step(
            &mut groups,
            &config,
            &sync_request(&follower, generation),
            now,
        );
        let assign = SyncRequest {
            assignments: vec![(follower.clone(), Bytes::from_static(b"follower"))],
            ..sync_request(&leader, generation)
        };
        let _ = sync_step(&mut groups, &config, &assign, now);
        let mut resumed_at = now;
        match opener {
            Opener::Join => {
                let _ = join_step(&mut groups, &config, &request("", &["x"]), now);
            }
            Opener::Leave => {
                let _ = leave(&mut groups, &[(other.as_str(), None)], now);
            }
            Opener::SessionEnd => resumed_at += Duration::from_secs(11),
        }

        let resumed = sync_resume_step(
            &mut groups,
            &group_id(),
            &follower,
            None,
            generation,
            resumed_at,
        );

        assert_eq!(
            groups[&group_id()].phase,
            Phase::PreparingRebalance,
            "{opener:?}"
        );
        let Step::Respond(synced) = resumed else {
            panic!("{opener:?}: the leader's sync answers the parked follower");
        };
        assert_eq!(synced.error, ERROR_NONE, "{opener:?}");
        assert_eq!(
            synced.assignment,
            Bytes::from_static(b"follower"),
            "{opener:?}"
        );
    }
}

/// A member rejoining an open barrier wants the NEXT generation. Handing it the previous
/// generation's uncollected answer lets it leave while the barrier still counts it.
#[test]
fn given_a_rejoin_into_an_open_barrier_should_drop_the_uncollected_answer() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (_leader, follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;
    assert!(
        groups[&group_id()].members[&follower]
            .join_response
            .is_some()
    );

    let _ = join_step(&mut groups, &config, &request("", &["x"]), now);
    assert_eq!(groups[&group_id()].phase, Phase::PreparingRebalance);

    match join_step(
        &mut groups,
        &config,
        &request(follower.as_str(), &["x"]),
        now,
    ) {
        Step::Wait { .. } => {}
        Step::Respond(result) => panic!(
            "a rejoin into an open barrier must park for the next generation, not replay \
             generation {} it never collected",
            result.generation_id
        ),
    }
    assert_eq!(groups[&group_id()].generation_id, generation);
}

/// A leader rejoining a stable group is how a Kafka client signals new topic metadata.
/// Replaying the generation instead would leave new partitions unassigned, with no error.
#[test]
fn given_a_leader_rejoin_while_stable_should_open_a_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();
    let (leader, _follower) = two_members(&mut groups, &config, &["x"], &["x"], now);
    let generation = groups[&group_id()].generation_id;
    let _ = sync_step(
        &mut groups,
        &config,
        &sync_request(&leader, generation),
        now,
    );
    assert_eq!(groups[&group_id()].phase, Phase::Stable);

    let _ = join_step(&mut groups, &config, &request(leader.as_str(), &["x"]), now);

    assert_eq!(
        groups[&group_id()].phase,
        Phase::PreparingRebalance,
        "a leader rejoin in Stable must open a rebalance, not replay the generation"
    );
}

#[test]
fn given_a_protocol_vote_majority_when_the_join_completes_should_select_that_protocol() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request("", &["x", "y"]),
        now,
    ));
    let _ = join_step(&mut groups, &config, &request("", &["y", "x"]), now);
    let _ = join_step(&mut groups, &config, &request("", &["y", "x"]), now);
    let _ = join_step(
        &mut groups,
        &config,
        &request(leader.as_str(), &["x", "y"]),
        now,
    );

    let group = &groups[&group_id()];
    assert_eq!(group.members.len(), 3);
    assert_eq!(group.generation_id, 2);
    assert_eq!(
        group.protocol_name.as_ref().map(StrBytes::as_str),
        Some("y"),
        "two of three members voted for y, so the leader's own first choice must lose"
    );
}

#[test]
fn given_a_tied_protocol_vote_when_the_join_completes_should_break_it_by_leader_order() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let (_, _) = two_members(&mut groups, &config, &["x", "y"], &["y", "x"], now);

    assert_eq!(
        groups[&group_id()]
            .protocol_name
            .as_ref()
            .map(StrBytes::as_str),
        Some("x"),
        "one vote each: the leader's list order decides"
    );
}

#[test]
fn given_no_shared_protocol_when_joining_should_return_inconsistent_group_protocol() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let _ = join_step(&mut groups, &config, &request("", &["x"]), now);
    let step = join_step(&mut groups, &config, &request("", &["z"]), now);

    assert_eq!(error_of(&step), ERROR_INCONSISTENT_GROUP_PROTOCOL);
}

#[test]
fn given_a_silent_member_when_the_join_deadline_passes_should_drop_it_and_move_the_leader() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    // Session timeouts far beyond the rebalance window, so what drops the silent member is
    // the join barrier and not its session expiring first.
    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 5),
        now,
    ));
    let follower = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 5),
        now,
    ));
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(leader.as_str(), &["x"], 600, 5),
        now,
    );
    assert_eq!(groups[&group_id()].generation_id, 2);

    // The follower rejoins with different protocol metadata, which forces a new rebalance.
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(follower.as_str(), &["x", "y"], 600, 5),
        now,
    );
    let step = join_resume_step(
        &mut groups,
        &group_id(),
        &follower,
        None,
        now + Duration::from_secs(5),
    );

    assert_eq!(error_of(&step), ERROR_NONE);
    let group = &groups[&group_id()];
    assert_eq!(group.generation_id, 3);
    assert_eq!(group.members.len(), 1);
    assert!(group.members.contains_key(&follower));
    assert_eq!(group.leader.as_ref(), Some(&follower));
}

#[test]
fn given_an_expired_session_when_a_request_ticks_should_evict_and_start_a_rebalance() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 5),
        now,
    ));
    let follower = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 10, 5),
        now,
    ));
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(leader.as_str(), &["x"], 600, 5),
        now,
    );

    let error = heartbeat_step(
        &mut groups,
        &group_id(),
        2,
        &leader,
        None,
        now + Duration::from_secs(11),
    );

    assert_eq!(error, ERROR_REBALANCE_IN_PROGRESS);
    let group = &groups[&group_id()];
    assert_eq!(group.members.len(), 1);
    assert!(!group.members.contains_key(&follower));
    assert_eq!(group.phase, Phase::PreparingRebalance);
}

#[test]
fn given_the_last_member_expired_when_a_request_ticks_should_remove_the_group() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let member = member_id_of(&join_step(&mut groups, &config, &request("", &["x"]), now));
    let error = heartbeat_step(
        &mut groups,
        &group_id(),
        1,
        &member,
        None,
        now + Duration::from_secs(11),
    );

    assert_eq!(error, ERROR_UNKNOWN_MEMBER_ID);
    assert!(groups.is_empty());
}

#[test]
fn given_an_unclaimed_member_id_when_it_expires_should_remove_the_group() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let mut pending = request("", &["x"]);
    pending.require_known_member_id = true;
    let step = join_step(&mut groups, &config, &pending, now);

    assert_eq!(error_of(&step), ERROR_MEMBER_ID_REQUIRED);
    assert!(!member_id_of(&step).is_empty());
    assert_eq!(groups[&group_id()].pending.len(), 1);
    assert!(groups[&group_id()].members.is_empty());

    let member = member_id_of(&step);
    let error = heartbeat_step(
        &mut groups,
        &group_id(),
        1,
        &member,
        None,
        now + Duration::from_secs(11),
    );
    assert_eq!(error, ERROR_UNKNOWN_MEMBER_ID);
    assert!(groups.is_empty());
}

#[test]
fn given_deadlines_from_every_source_when_computing_the_next_one_should_pick_the_earliest() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let leader = member_id_of(&join_step(
        &mut groups,
        &config,
        &request_with("", &["x"], 600, 5),
        now,
    ));
    let _ = join_step(&mut groups, &config, &request_with("", &["x"], 30, 5), now);
    let _ = join_step(
        &mut groups,
        &config,
        &request_with(leader.as_str(), &["x"], 600, 5),
        now,
    );

    // Completing a join sets a sync deadline one rebalance timeout out, earlier than either
    // member's session.
    assert_eq!(
        groups[&group_id()].next_deadline(),
        Some(now + Duration::from_secs(5))
    );
}

#[test]
fn given_an_unknown_group_when_a_member_id_is_sent_should_return_unknown_member_id() {
    let config = config();
    let mut groups = Groups::new();
    let now = Instant::now();

    let step = join_step(&mut groups, &config, &request("stale-member", &["x"]), now);

    assert_eq!(error_of(&step), ERROR_UNKNOWN_MEMBER_ID);
    assert!(groups.is_empty(), "a rejected join must not create a group");
}
