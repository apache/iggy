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

use std::cell::{Cell, RefCell};

use bytes::Bytes;
use consensus::{PartitionsHandle, Sequencer, Status};
use iggy_binary_protocol::{
    Command, ConsensusHeader, DoViewChangeHeader, GenericHeader, PrepareOkHeader,
    PrepareProgressHeader, ReplyHeader, RequestStartViewHeader, result_code,
};
use iggy_common::Durability;
use journal::Journal;
use message_bus::MessageBus;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;

use crate::client::SimClient;
use crate::packet::{Packet, ProcessId};
use crate::partition_repair_driver_tests::{
    is_commit_for, is_request_prepares_for, prepare_for, sized_cluster,
};
use crate::stale_prepare_commit_tests::polled;
use crate::tests::submit_and_wait_for_reply;
use crate::unservable_op_view_change_tests::{
    is_group_do_view_change, is_group_prepare, is_group_repair_request, namespace, set_link_drops,
};
use crate::{PartitionConsensusState, Simulator, setup_reply_is_transient};

const UNANNOUNCED_SEED: u64 = 0x5EED_A110;
const TWO_MEMBER_SEED: u64 = 0x5EED_A120;
const FIVE_MEMBER_SEED: u64 = 0x5EED_A150;
const SEVEN_MEMBER_SEED: u64 = 0x5EED_A170;
const ACKER_SEED: u64 = 0x5EED_A1AC;
const WIPED_ACKER_SEED: u64 = 0x5EED_A1AD;
const WIPED_METADATA_SEED: u64 = 0x5EED_A1AE;
const UNWRITTEN_SEED: u64 = 0x5EED_A1AF;
const STALE_VOTE_SEED: u64 = 0x5EED_A1B0;
const LOST_VOTER_SEED: u64 = 0x5EED_A1B1;
/// Leads the first view of every group here.
const OLD_PRIMARY: u8 = 0;
/// The one backup that receives the op, and the candidate of the next view.
const HOLDER: u8 = 1;
/// Never receives the op from the first view.
const ABSENT: u8 = 2;
const THREE_MEMBERS: [u8; 3] = [OLD_PRIMARY, HOLDER, ABSENT];
const WARMUP_SENDS: usize = 2;
const NEW_SENDS: usize = 3;
/// Covers a heartbeat timeout (`NORMAL_HEARTBEAT_TICKS`, 500) and several view-change rounds.
const SETTLE_STEPS: usize = 5_000;
/// Over twice the idle backup timeout (`IDLE_HEARTBEAT_TIMEOUT_TICKS`, 1200).
const BLOCKED_STEPS: usize = 3_000;
/// Lets the primary finish its own write of a prepare it holds.
const WRITE_STEPS: usize = 100;
const UNANNOUNCED: &str = "durable-but-unannounced";
const ACKNOWLEDGED: &str = "acknowledged";

thread_local! {
    /// Highest op of the group whose `PrepareOk` the holder sent and the link dropped.
    static WITHHELD_ACK_OP: Cell<u64> = const { Cell::new(0) };
    /// The `DoViewChange` frames a voter sent to the next view's candidate and the network held.
    static HELD_VOTES: RefCell<Vec<Message<GenericHeader>>> = const { RefCell::new(Vec::new()) };
}

/// Which survivor starts the view that recovers the unannounced op.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Candidate {
    /// The holder leads the next view from its own copy.
    Holder,
    /// The holder's view stalls, so the replica without the op leads the view after it.
    Absent,
}

/// Which member of a two-member group goes down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Down {
    Primary,
    Backup,
}

/// The survivors' group after they recovered the op the old primary never announced.
struct Recovered {
    sim: Simulator,
    client: SimClient,
    op: u64,
    checksum: u128,
    new_primary: u8,
    expected: Vec<(u64, String)>,
}

#[test]
fn given_an_op_durable_on_the_primary_and_one_backup_when_the_primary_crashes_before_announcing_it_should_commit_it_at_its_offset_and_catch_the_old_primary_up()
 {
    for candidate in [Candidate::Holder, Candidate::Absent] {
        let Recovered {
            mut sim,
            op,
            checksum,
            new_primary,
            expected,
            ..
        } = lose_the_primary_of_an_unannounced_op(candidate);

        sim.replica_restart(OLD_PRIMARY);
        step_until(
            &mut sim,
            "the old primary never caught up with the survivors",
            |sim| {
                (settled(sim, &THREE_MEMBERS).is_some() && committed(sim, &THREE_MEMBERS, op))
                    .then_some(())
            },
        );
        let reference = journaled_checksums(&sim, new_primary, op);
        for replica in THREE_MEMBERS {
            assert_eq!(
                journaled_checksums(&sim, replica, op),
                reference,
                "{candidate:?}: replica {replica} journals another history than primary {new_primary}"
            );
            assert_eq!(
                polled(&mut sim, replica, namespace()),
                expected,
                "{candidate:?}: replica {replica} serves another log than the recovered one"
            );
        }
        assert_eq!(reference.last(), Some(&(op, checksum)));
    }
}

#[test]
fn given_an_op_durable_on_the_primary_and_one_backup_when_the_primary_never_returns_should_commit_new_sends_after_it()
 {
    let Recovered {
        mut sim,
        client,
        op,
        checksum,
        new_primary,
        mut expected,
    } = lose_the_primary_of_an_unannounced_op(Candidate::Holder);
    let survivors = [HOLDER, ABSENT];

    let mut last_op = op;
    for index in 0..NEW_SENDS {
        let payload = format!("after-the-loss-{index}");
        let commit = commit_send(&mut sim, &client, new_primary, &payload);
        assert!(
            commit > last_op,
            "{payload} committed at op {commit} at or below op {last_op}"
        );
        last_op = commit;
        expected.push(((WARMUP_SENDS + 1 + index) as u64, payload));
    }
    step_until(&mut sim, "a survivor never applied the new sends", |sim| {
        committed(sim, &survivors, last_op).then_some(())
    });

    let reference = journaled_checksums(&sim, new_primary, last_op);
    assert!(
        reference.contains(&(op, checksum)),
        "the new sends replaced the recovered op {op}: {reference:?}"
    );
    for replica in survivors {
        assert_eq!(
            journaled_checksums(&sim, replica, last_op),
            reference,
            "replica {replica} journals another history than primary {new_primary}"
        );
        assert_eq!(
            polled(&mut sim, replica, namespace()),
            expected,
            "replica {replica} serves another log than the survivors committed"
        );
    }
}

#[test]
fn given_a_two_member_group_when_one_member_is_down_should_start_no_view_until_it_returns_and_keep_the_acknowledged_send()
 {
    for down in [Down::Primary, Down::Backup] {
        two_member_group_waits_for_its_peer(down);
    }
}

#[test]
fn given_a_five_member_group_when_its_primary_and_two_backups_are_down_should_start_no_view_until_every_member_is_up_and_keep_the_send()
 {
    election_waits_for_every_member(FIVE_MEMBER_SEED, 5, &[0, 3, 4], 4);
}

#[test]
fn given_a_seven_member_group_when_its_primary_and_two_backups_are_down_should_start_no_view_until_every_member_is_up_and_keep_the_send()
 {
    // Four survivors hold a write quorum of three and still need a fifth trusted vote.
    election_waits_for_every_member(SEVEN_MEMBER_SEED, 7, &[0, 5, 6], 6);
}

#[test]
fn given_a_primary_and_its_only_acker_when_both_lose_power_right_after_the_reply_should_lose_the_send_only_under_replicated_durability()
 {
    for durability in [Durability::Replicated, Durability::Persisted] {
        lose_power_after_the_reply(durability);
    }
}

#[test]
fn given_one_backup_holding_an_acknowledged_send_when_the_primary_crashes_should_repair_the_send_in_the_new_view()
 {
    let (mut sim, client, first_view) = fresh_group(ACKER_SEED, 3, Durability::Replicated);
    isolate_absent(&mut sim, true);
    let op = commit_send(&mut sim, &client, OLD_PRIMARY, ACKNOWLEDGED);
    let checksum = journaled(&sim, OLD_PRIMARY, op).expect("the primary holds the acknowledged op");
    assert_eq!(journaled(&sim, HOLDER, op), Some(checksum));
    assert_eq!(journaled(&sim, ABSENT, op), None);

    sim.replica_crash(OLD_PRIMARY);
    step_until(&mut sim, "the holder never started the new view", |sim| {
        settled(sim, &[HOLDER]).filter(|(view, _)| *view > first_view)
    });
    assert_eq!(journaled(&sim, ABSENT, op), None);
    isolate_absent(&mut sim, false);
    let survivors = [HOLDER, ABSENT];
    step_until(
        &mut sim,
        "the new view never applied the acknowledged op",
        |sim| committed(sim, &survivors, op).then_some(()),
    );
    for replica in survivors {
        assert_eq!(journaled(&sim, replica, op), Some(checksum));
        assert_eq!(
            polled(&mut sim, replica, namespace()),
            vec![(0, ACKNOWLEDGED.to_owned())]
        );
    }
}

/// The holder acknowledges an op that commits, then returns without its storage
/// while the primary is down. With the replica that never received the op it is a
/// view-change quorum by count, so both must wait for the primary and keep the op.
#[test]
fn given_an_acker_that_returns_without_its_storage_when_the_primary_is_down_should_wait_and_keep_the_op()
 {
    let (mut sim, client, first_view) = fresh_group(WIPED_ACKER_SEED, 3, Durability::Persisted);
    let warm_op = commit_send(&mut sim, &client, OLD_PRIMARY, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });

    isolate_absent(&mut sim, true);
    let op = commit_send(&mut sim, &client, OLD_PRIMARY, ACKNOWLEDGED);
    let checksum =
        journaled(&sim, OLD_PRIMARY, op).expect("the primary journals the op it committed");
    assert_eq!(
        journaled(&sim, ABSENT, op),
        None,
        "replica {ABSENT} received op {op}"
    );

    sim.replica_crash(HOLDER);
    sim.replica_crash(OLD_PRIMARY);
    sim.replica_restart_losing_partitions(HOLDER, &[namespace()]);
    isolate_absent(&mut sim, false);
    let survivors = [HOLDER, ABSENT];
    for _ in 0..BLOCKED_STEPS {
        sim.step();
        assert!(
            settled(&sim, &survivors).is_none_or(|(view, _)| view == first_view),
            "a view started without the replica holding op {op}: {}",
            describe(&sim)
        );
    }

    let holder_recovering = |sim: &Simulator| {
        sim.replicas[usize::from(HOLDER)]
            .partition_shard(namespace())
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .expect("the restarted backup hosts the partition")
            .consensus()
            .is_storage_recovering()
    };
    assert!(holder_recovering(&sim));
    sim.replica_restart(OLD_PRIMARY);
    step_until(
        &mut sim,
        "the group never recovered the acknowledged op",
        |sim| {
            (settled(sim, &THREE_MEMBERS).is_some() && committed(sim, &THREE_MEMBERS, op))
                .then_some(())
        },
    );
    assert!(!holder_recovering(&sim));
    let counts = sim.transfer_history.partition_counts(namespace(), HOLDER);
    assert_eq!(counts.nonempty_completions, 1);
    for replica in THREE_MEMBERS {
        assert_eq!(
            polled(&mut sim, replica, namespace()),
            vec![(0, "warmup".to_owned()), (1, ACKNOWLEDGED.to_owned())]
        );
        if replica == HOLDER {
            continue;
        }
        assert_eq!(
            journaled(&sim, replica, op),
            Some(checksum),
            "replica {replica} holds another prepare at op {op}"
        );
    }
}

/// The candidate of the next metadata view votes to leave its view and withdraws.
/// The third voter counted that vote and sent a `DoViewChange` the network holds
/// while its metadata is wiped. Its new life acknowledges an op the candidate never
/// received, the primary crashes before either backup learns the op committed, and
/// the held vote then reaches the candidate. The op must survive.
#[test]
fn given_a_wiped_voter_whose_earlier_do_view_change_is_delayed_when_it_rejoins_and_acknowledges_should_keep_the_op()
 {
    const CANDIDATE: u8 = HOLDER;
    const WIPED: u8 = ABSENT;
    HELD_VOTES.with_borrow_mut(Vec::clear);
    let (mut sim, client) = sized_cluster(STALE_VOTE_SEED, 3, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });
    let view = metadata_view(&sim, OLD_PRIMARY);
    assert_eq!(view % 3, u32::from(OLD_PRIMARY));
    hold_a_vote_for_the_next_view(&mut sim, view);

    sim.replica_crash(WIPED);
    sim.replica_restart_losing_metadata(WIPED);
    for peer in [OLD_PRIMARY, CANDIDATE] {
        set_link_drops(&mut sim, WIPED, peer, None);
    }
    step_until(&mut sim, "the wiped voter never rejoined the view", |sim| {
        sim.metadata_consensus(usize::from(WIPED))
            .is_some_and(|consensus| {
                consensus.status() == Status::Normal
                    && consensus.view() == view
                    && consensus.commit_min() >= warm_op
            })
            .then_some(())
    });

    set_link_drops(
        &mut sim,
        OLD_PRIMARY,
        CANDIDATE,
        Some(|packet| is_metadata_prepare(packet) || is_metadata_commit(packet)),
    );
    set_link_drops(&mut sim, OLD_PRIMARY, WIPED, Some(is_metadata_commit));
    for holder in [OLD_PRIMARY, WIPED] {
        set_link_drops(
            &mut sim,
            CANDIDATE,
            holder,
            Some(is_metadata_repair_request),
        );
    }
    let op = create_stream(&mut sim, &client, ACKNOWLEDGED);
    let checksum = metadata_journaled(&sim, OLD_PRIMARY, op)
        .expect("the primary journals the op it committed");
    assert_eq!(metadata_journaled(&sim, WIPED, op), Some(checksum));
    assert_eq!(metadata_journaled(&sim, CANDIDATE, op), None);
    sim.replica_crash(OLD_PRIMARY);

    for vote in HELD_VOTES.with_borrow_mut(std::mem::take) {
        sim.network.submit(
            ProcessId::Replica(WIPED),
            ProcessId::Replica(CANDIDATE),
            vote,
        );
    }
    for _ in 0..BLOCKED_STEPS {
        sim.step();
    }
    for (from, to) in [
        (OLD_PRIMARY, CANDIDATE),
        (OLD_PRIMARY, WIPED),
        (CANDIDATE, OLD_PRIMARY),
        (CANDIDATE, WIPED),
    ] {
        set_link_drops(&mut sim, from, to, None);
    }
    sim.replica_restart(OLD_PRIMARY);
    step_until(
        &mut sim,
        "the group never kept the acknowledged op",
        |sim| {
            (THREE_MEMBERS
                .iter()
                .all(|&replica| metadata_journaled(sim, replica, op) == Some(checksum))
                && metadata_committed(sim, &THREE_MEMBERS, op))
            .then_some(())
        },
    );
}

/// The holder acknowledges a metadata op that commits and returns at view 0 with
/// an empty directory, while neither it nor the replica without the op reaches the
/// primary. Their votes are a quorum by count, so they must wait and keep the op.
#[test]
fn given_a_metadata_acker_that_returns_with_an_empty_directory_when_the_primary_is_unreachable_should_wait_and_keep_the_op()
 {
    let (mut sim, client) = sized_cluster(WIPED_METADATA_SEED, 3, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });

    set_link_drops(&mut sim, OLD_PRIMARY, ABSENT, Some(is_metadata_prepare));
    for peer in [OLD_PRIMARY, HOLDER] {
        set_link_drops(&mut sim, ABSENT, peer, Some(is_metadata_repair_request));
    }
    let op = create_stream(&mut sim, &client, ACKNOWLEDGED);
    let checksum = metadata_journaled(&sim, OLD_PRIMARY, op)
        .expect("the primary journals the op it committed");
    assert_eq!(
        metadata_journaled(&sim, HOLDER, op),
        Some(checksum),
        "replica {HOLDER} never acknowledged op {op}"
    );
    assert_eq!(
        metadata_journaled(&sim, ABSENT, op),
        None,
        "replica {ABSENT} received op {op}"
    );

    sim.replica_crash(HOLDER);
    set_primary_links(&mut sim, false);
    sim.replica_restart_losing_metadata(HOLDER);
    for _ in 0..BLOCKED_STEPS {
        sim.step();
        assert!(
            [HOLDER, ABSENT].iter().all(|&replica| {
                sim.metadata_consensus(usize::from(replica))
                    .is_none_or(|consensus| {
                        consensus.status() != Status::Normal || consensus.view() == 0
                    })
            }),
            "a metadata view started without the replica holding op {op}"
        );
    }

    set_link_drops(&mut sim, OLD_PRIMARY, ABSENT, None);
    for peer in [OLD_PRIMARY, HOLDER] {
        set_link_drops(&mut sim, ABSENT, peer, None);
    }
    set_primary_links(&mut sim, true);
    step_until(
        &mut sim,
        "the group never recovered the committed op",
        |sim| {
            THREE_MEMBERS
                .iter()
                .all(|&replica| metadata_journaled(sim, replica, op) == Some(checksum))
                .then_some(())
        },
    );
}

/// A persisted group that never took a write restarts on every member in view 0.
/// Their empty untrusted votes come from real journals, so they must elect.
#[test]
fn given_a_persisted_partition_never_written_when_every_member_restarts_should_elect_and_accept_a_send()
 {
    let (mut sim, client, first_view) = fresh_group(UNWRITTEN_SEED, 3, Durability::Persisted);
    assert_eq!(first_view, 0, "the group left view 0 before the restart");

    for replica in THREE_MEMBERS {
        sim.replica_crash(replica);
    }
    for replica in THREE_MEMBERS {
        sim.replica_restart(replica);
    }
    let (_, primary) = step_until(&mut sim, "the restarted group never elected", |sim| {
        settled(sim, &THREE_MEMBERS)
    });
    commit_send(&mut sim, &client, primary, ACKNOWLEDGED);
}

/// One voter of three is lost for good and a second restarts. The restarted
/// voter waits for the lost one until it asks the survivor to retire it. The
/// group then commits on two voters, the lost voter's old disk is refused, and
/// it rejoins once its metadata store is empty.
#[test]
fn given_a_lost_voter_and_a_restarted_voter_when_the_restarted_one_retires_it_should_commit_and_refuse_its_old_disk()
 {
    const SURVIVOR: u8 = OLD_PRIMARY;
    const RESTARTED: u8 = HOLDER;
    const LOST: u8 = ABSENT;
    const FENCE_STEPS: usize = 300;
    let (mut sim, client) = sized_cluster(LOST_VOTER_SEED, 3, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });

    sim.replica_crash(LOST);
    sim.replica_crash(RESTARTED);
    sim.replica_restart(RESTARTED);
    for _ in 0..FENCE_STEPS {
        sim.step();
    }
    let waiting = sim
        .metadata_consensus(usize::from(RESTARTED))
        .expect("a voter runs metadata consensus");
    assert!(waiting.awaits_recovery_view());
    assert_eq!(waiting.recovery_view_awaited(), 1 << LOST);

    sim.replica_crash(RESTARTED);
    sim.replica_restart_retiring(RESTARTED, &[LOST]);
    step_until(
        &mut sim,
        "the restarted voter never bound its view",
        |sim| {
            sim.metadata_consensus(usize::from(RESTARTED))
                .is_some_and(|consensus| !consensus.awaits_recovery_view())
                .then_some(())
        },
    );
    let resumed_op = create_stream(&mut sim, &client, "after the retirement");
    step_until(&mut sim, "two voters never committed", |sim| {
        metadata_committed(sim, &[SURVIVOR, RESTARTED], resumed_op).then_some(())
    });
    for survivor in [SURVIVOR, RESTARTED] {
        assert_eq!(
            sim.outboxes[usize::from(survivor)].retired_nodes(),
            1 << LOST
        );
    }

    sim.replica_restart(LOST);
    for _ in 0..FENCE_STEPS {
        sim.step();
    }
    let refused_op = create_stream(&mut sim, &client, "while the old disk is refused");
    let old_disk = sim
        .metadata_consensus(usize::from(LOST))
        .expect("a voter runs metadata consensus");
    assert!(old_disk.awaits_recovery_view());
    assert_eq!(
        old_disk.retired_by(),
        (1 << SURVIVOR) | (1 << RESTARTED),
        "both survivors tell the old disk it was retired"
    );
    assert!(old_disk.commit_min() < refused_op);

    sim.replica_crash(LOST);
    sim.replica_restart_losing_metadata(LOST);
    step_until(&mut sim, "the emptied voter never rejoined", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, refused_op).then_some(())
    });
    for survivor in [SURVIVOR, RESTARTED] {
        assert_eq!(sim.outboxes[usize::from(survivor)].retired_nodes(), 0);
    }
    let rejoined_op = create_stream(&mut sim, &client, "after the rejoin");
    step_until(
        &mut sim,
        "the group of three never committed again",
        |sim| metadata_committed(sim, &THREE_MEMBERS, rejoined_op).then_some(()),
    );
}

/// `waiting` restarts while `lost` is down and hears from every live voter
/// before any of them retired `lost`. Then `retiring` restarts with
/// `--lost-voter lost`, so every live voter retires it. `waiting` must bind
/// without a second restart, and the live voters commit again.
fn rejoin_after_a_late_retirement(replicas: u8, waiting: u8, retiring: u8, lost: u8) {
    let members: Vec<u8> = (0..replicas).collect();
    let live: Vec<u8> = members
        .iter()
        .copied()
        .filter(|&member| member != lost)
        .collect();
    let (mut sim, client) = sized_cluster(LOST_VOTER_SEED, replicas, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &members, warm_op).then_some(())
    });

    sim.replica_crash(lost);
    sim.replica_crash(waiting);
    sim.replica_restart(waiting);
    step_until(
        &mut sim,
        "the live voters never answered the probe",
        |sim| {
            sim.metadata_consensus(usize::from(waiting))
                .is_some_and(|consensus| consensus.recovery_view_awaited() == 1 << lost)
                .then_some(())
        },
    );

    sim.replica_crash(retiring);
    sim.replica_restart_retiring(retiring, &[lost]);
    step_until(&mut sim, "the waiting voter never bound its view", |sim| {
        sim.metadata_consensus(usize::from(waiting))
            .is_some_and(|consensus| !consensus.awaits_recovery_view())
            .then_some(())
    });
    let leader = step_until(
        &mut sim,
        "the live voters never elected",
        Simulator::metadata_leader,
    );
    // The new primary drops a request while it still commits the previous one
    // of the same client, and the test sends each request once.
    step_until(&mut sim, "the primary never committed the warmup", |sim| {
        metadata_committed(sim, &[leader], warm_op).then_some(())
    });
    let request = client.create_stream("after the retirement");
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), leader, request);
    assert_eq!(result_code(reply.body()), Some(0));
    let op = sim
        .metadata_consensus(usize::from(leader))
        .expect("the primary hosts the metadata plane")
        .sequencer()
        .current_sequence();
    step_until(&mut sim, "the live voters never committed", |sim| {
        metadata_committed(sim, &live, op).then_some(())
    });
}

#[test]
fn given_three_voters_when_the_lost_one_is_retired_after_the_probe_was_answered_should_bind_and_commit()
 {
    rejoin_after_a_late_retirement(3, HOLDER, OLD_PRIMARY, ABSENT);
}

#[test]
fn given_four_voters_when_the_lost_one_is_retired_after_the_probe_was_answered_should_bind_and_commit()
 {
    rejoin_after_a_late_retirement(4, HOLDER, ABSENT, 3);
}

/// Node 1 restarts and waits for its recovery view while the network holds
/// the answers of node 0, which still retires the lost node 2. Node 2 then
/// restarts with an empty store, and both voters lift its retirement. The
/// first held answer, older than the lift, must not retire node 2 again.
#[test]
fn given_a_lifted_retirement_when_an_older_recovery_reply_arrives_should_keep_the_node_and_commit()
{
    const ANSWERING: u8 = OLD_PRIMARY;
    const WAITING: u8 = HOLDER;
    const LOST: u8 = ABSENT;
    /// Long enough for a resubmitted frame to arrive and be handled.
    const LATE_DELIVERY_STEPS: usize = 300;
    let (mut sim, client) = sized_cluster(LOST_VOTER_SEED, 3, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });
    let retired = |sim: &Simulator, node: u8| sim.outboxes[usize::from(node)].retired_nodes();

    sim.replica_crash(LOST);
    sim.replica_crash(WAITING);
    sim.replica_restart_retiring(WAITING, &[LOST]);
    step_until(&mut sim, "the voters never retired node 2", |sim| {
        [ANSWERING, WAITING]
            .iter()
            .all(|&node| retired(sim, node) == 1 << LOST)
            .then_some(())
    });

    let (answering, waiting) = (ProcessId::Replica(ANSWERING), ProcessId::Replica(WAITING));
    *sim.network.link_capture_packet_fn(answering, waiting) = Some(is_metadata_recovery_reply);
    sim.replica_crash(WAITING);
    sim.replica_restart(WAITING);
    let mut held = Vec::new();
    for _ in 0..SETTLE_STEPS {
        sim.step();
        held.extend(sim.network.take_captured());
        if !held.is_empty() {
            break;
        }
    }
    let stale = held
        .into_iter()
        .next()
        .expect("node 0 never answered the probe of node 1");
    let names_lost = bytemuck::checked::from_bytes::<PrepareProgressHeader>(
        &stale.message.as_slice()[..size_of::<PrepareProgressHeader>()],
    )
    .retired_nodes
        & 1 << LOST
        != 0;
    assert!(
        names_lost,
        "the held answer must name the retirement of node 2"
    );

    sim.replica_restart_losing_metadata(LOST);
    step_until(
        &mut sim,
        "the voters never lifted the retirement of node 2",
        |sim| {
            [ANSWERING, WAITING]
                .iter()
                .all(|&node| retired(sim, node) == 0)
                .then_some(())
        },
    );
    assert!(
        sim.metadata_consensus(usize::from(WAITING))
            .is_some_and(consensus::VsrConsensus::awaits_recovery_view),
        "node 1 must still wait for its recovery view"
    );
    // The answers of node 0 from after the lift stay held, so node 1 still
    // waits for its recovery view when the held answer arrives. Only a reply
    // to a boot that waits can retire a node.
    *sim.network.link_capture_packet_fn(answering, waiting) =
        Some(is_recovery_reply_after_the_lift);
    let _: Vec<Packet> = sim.network.take_captured();
    sim.network.resubmit(stale);
    for _ in 0..LATE_DELIVERY_STEPS {
        sim.step();
        assert_eq!(
            retired(&sim, WAITING),
            0,
            "an answer older than the lift retired node 2 again"
        );
    }
    *sim.network.link_capture_packet_fn(answering, waiting) = None;

    step_until(&mut sim, "node 2 never caught up", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });
    sim.replica_crash(ANSWERING);
    let leader = step_until(
        &mut sim,
        "nodes 1 and 2 never elected",
        Simulator::metadata_leader,
    );
    let request = client.create_stream("after the lift");
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), leader, request);
    assert_eq!(result_code(reply.body()), Some(0));
}

fn is_metadata_recovery_reply(packet: &Packet) -> bool {
    packet.message.header().command == Command::PrepareProgress && {
        let header: &PrepareProgressHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<PrepareProgressHeader>()],
        );
        header.kind == PrepareProgressHeader::RECOVERY_REPLY && header.group == METADATA_GROUP
    }
}

/// A metadata recovery reply that no longer names node 2 retired, as every
/// answer sent after the lift.
fn is_recovery_reply_after_the_lift(packet: &Packet) -> bool {
    is_metadata_recovery_reply(packet) && {
        let header: &PrepareProgressHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<PrepareProgressHeader>()],
        );
        header.retired_nodes & 1 << ABSENT == 0
    }
}

/// A restarted voter asks to retire a voter that is in fact running. The
/// survivor refuses, the restarted voter binds on that voter's own answer, and
/// no node is retired.
#[test]
fn given_a_retirement_request_for_a_reachable_voter_when_the_restarted_one_binds_should_retire_nothing()
 {
    const RESTARTED: u8 = HOLDER;
    const REACHABLE: u8 = ABSENT;
    let (mut sim, client) = sized_cluster(LOST_VOTER_SEED, 3, 1);
    sim.register_client_with_primary(&client);
    let warm_op = create_stream(&mut sim, &client, "warmup");
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });

    sim.replica_crash(RESTARTED);
    sim.replica_restart_retiring(RESTARTED, &[REACHABLE]);
    step_until(
        &mut sim,
        "the restarted voter never bound its view",
        |sim| {
            sim.metadata_consensus(usize::from(RESTARTED))
                .is_some_and(|consensus| !consensus.awaits_recovery_view())
                .then_some(())
        },
    );
    let op = create_stream(&mut sim, &client, "after the refused retirement");
    step_until(&mut sim, "the group of three never committed", |sim| {
        metadata_committed(sim, &THREE_MEMBERS, op).then_some(())
    });
    for replica in THREE_MEMBERS {
        assert_eq!(sim.outboxes[usize::from(replica)].retired_nodes(), 0);
    }
}

/// The old primary crashes holding an op only the holder acknowledged, and the survivors elect.
fn lose_the_primary_of_an_unannounced_op(candidate: Candidate) -> Recovered {
    WITHHELD_ACK_OP.with(|withheld| withheld.set(0));
    let (mut sim, client, first_view) = fresh_group(UNANNOUNCED_SEED, 3, Durability::Persisted);

    let mut expected = Vec::new();
    let mut warm_op = 0;
    for index in 0..WARMUP_SENDS {
        let payload = format!("warmup-{index}");
        warm_op = commit_send(&mut sim, &client, OLD_PRIMARY, &payload);
        expected.push((index as u64, payload));
    }
    step_until(&mut sim, "a replica never applied the warmup", |sim| {
        committed(sim, &THREE_MEMBERS, warm_op).then_some(())
    });

    let (op, checksum) = prepare_without_announcing(&mut sim, &client, warm_op);

    sim.replica_crash(OLD_PRIMARY);
    isolate_absent(&mut sim, false);
    set_link_drops(&mut sim, HOLDER, OLD_PRIMARY, None);
    if candidate == Candidate::Absent {
        set_link_drops(&mut sim, ABSENT, HOLDER, Some(is_group_do_view_change));
    }
    let survivors = [HOLDER, ABSENT];
    let (_, new_primary) = step_until(&mut sim, "the survivors never started a view", |sim| {
        settled(sim, &survivors).filter(|(view, _)| *view > first_view)
    });
    let expected_primary = match candidate {
        Candidate::Holder => HOLDER,
        Candidate::Absent => ABSENT,
    };
    assert_eq!(
        new_primary, expected_primary,
        "{candidate:?}: wrong primary"
    );
    set_link_drops(&mut sim, ABSENT, HOLDER, None);
    step_until(&mut sim, "the survivors never committed the op", |sim| {
        committed(sim, &survivors, op).then_some(())
    });

    expected.push((WARMUP_SENDS as u64, UNANNOUNCED.to_owned()));
    for replica in survivors {
        assert_eq!(
            journaled(&sim, replica, op),
            Some(checksum),
            "{candidate:?}: replica {replica} committed another prepare at op {op}"
        );
        assert_eq!(
            polled(&mut sim, replica, namespace()),
            expected,
            "{candidate:?}: replica {replica} does not serve the op at its offset"
        );
    }
    Recovered {
        sim,
        client,
        op,
        checksum,
        new_primary,
        expected,
    }
}

/// Prepares an op that only the holder writes, with its acknowledgment dropped on the way.
fn prepare_without_announcing(
    sim: &mut Simulator,
    client: &SimClient,
    warm_op: u64,
) -> (u64, u128) {
    isolate_absent(sim, true);
    set_link_drops(sim, HOLDER, OLD_PRIMARY, Some(withhold_group_prepare_ok));
    sim.discover_partition_contexts(client);
    let request = client.send_messages(namespace(), &[Bytes::from_static(UNANNOUNCED.as_bytes())]);
    let request_id = request.header().request;
    sim.submit_request(client.client_id(), OLD_PRIMARY, request.into_generic());
    let op = warm_op + 1;
    // Persisted acks only a durable write, so the dropped ack proves the holder's copy is on disk.
    let mut acknowledged = false;
    for _ in 0..SETTLE_STEPS {
        assert_unanswered(&sim.step(), request_id);
        if WITHHELD_ACK_OP.with(Cell::get) >= op {
            acknowledged = true;
            break;
        }
    }
    assert!(
        acknowledged,
        "the holder never acknowledged op {op}: {}",
        describe(sim)
    );
    for _ in 0..WRITE_STEPS {
        assert_unanswered(&sim.step(), request_id);
    }
    let checksum =
        journaled(sim, OLD_PRIMARY, op).expect("the old primary journals the op it prepared");
    assert_eq!(journaled(sim, HOLDER, op), Some(checksum));
    assert_eq!(
        journaled(sim, ABSENT, op),
        None,
        "replica {ABSENT} received op {op}"
    );
    for replica in THREE_MEMBERS {
        assert_eq!(
            state(sim, replica).map(|state| state.commit_min),
            Some(warm_op),
            "replica {replica} committed op {op} before the old primary crashed"
        );
    }
    (op, checksum)
}

fn two_member_group_waits_for_its_peer(down: Down) {
    const MEMBERS: [u8; 2] = [0, 1];
    let (mut sim, client, first_view) = fresh_group(TWO_MEMBER_SEED, 2, Durability::Persisted);
    let acknowledged_op = commit_send(&mut sim, &client, OLD_PRIMARY, ACKNOWLEDGED);
    let checksum = journaled(&sim, OLD_PRIMARY, acknowledged_op)
        .expect("the primary journals the acknowledged send");
    step_until(&mut sim, "the backup never applied the send", |sim| {
        committed(sim, &MEMBERS, acknowledged_op).then_some(())
    });

    let crashed = match down {
        Down::Primary => OLD_PRIMARY,
        Down::Backup => 1 - OLD_PRIMARY,
    };
    let survivor = 1 - crashed;
    sim.replica_crash(crashed);
    if down == Down::Backup {
        sim.discover_partition_contexts(&client);
        sim.submit_request(
            client.client_id(),
            survivor,
            client
                .send_messages(namespace(), &[Bytes::from_static(b"never-acknowledged")])
                .into_generic(),
        );
    }
    assert!(
        wait_without_a_view(
            &mut sim,
            &[survivor],
            first_view,
            &format!("{down:?}: a lone member")
        ),
        "{down:?}: replica {survivor} never tried to leave the view of its lost peer: {}",
        describe(&sim)
    );
    assert_eq!(
        state(&sim, survivor).map(|state| state.commit_min),
        Some(acknowledged_op),
        "{down:?}: replica {survivor} committed alone"
    );

    sim.replica_restart(crashed);
    let (_, new_primary) = step_until(&mut sim, "the pair never elected again", |sim| {
        settled(sim, &MEMBERS).filter(|(view, _)| *view > first_view)
    });
    for replica in MEMBERS {
        assert_eq!(
            journaled(&sim, replica, acknowledged_op),
            Some(checksum),
            "{down:?}: replica {replica} lost the acknowledged send"
        );
    }
    let new_op = commit_send(&mut sim, &client, new_primary, "after-the-return");
    assert!(new_op > acknowledged_op);
    step_until(
        &mut sim,
        "a member never applied the send after the return",
        |sim| committed(sim, &MEMBERS, new_op).then_some(()),
    );
    assert_eq!(
        journaled_checksums(&sim, 0, new_op),
        journaled_checksums(&sim, 1, new_op),
        "{down:?}: the members journal different histories"
    );
    let served = polled(&mut sim, 0, namespace());
    assert_eq!(
        served,
        polled(&mut sim, 1, namespace()),
        "{down:?}: the members serve different logs"
    );
    assert_eq!(served.first(), Some(&(0, ACKNOWLEDGED.to_owned())));
    assert_eq!(
        served.last().map(|(_, payload)| payload.as_str()),
        Some("after-the-return")
    );
}

/// Crashes `crashed`, which leaves the survivors short of a view-change quorum,
/// then restarts `returning`, which used to complete one. A restarted member is
/// fenced and adds no trusted vote, so the group waits for every member, then
/// starts a view that keeps the acknowledged send.
fn election_waits_for_every_member(seed: u64, replicas: u8, crashed: &[u8], returning: u8) {
    let members: Vec<u8> = (0..replicas).collect();
    let (mut sim, client, first_view) = fresh_group(seed, replicas, Durability::Persisted);
    let acknowledged_op = commit_send(&mut sim, &client, OLD_PRIMARY, ACKNOWLEDGED);
    let checksum = journaled(&sim, OLD_PRIMARY, acknowledged_op)
        .expect("the primary journals the acknowledged send");
    step_until(&mut sim, "a backup never applied the send", |sim| {
        committed(sim, &members, acknowledged_op).then_some(())
    });

    for &replica in crashed {
        sim.replica_crash(replica);
    }
    let mut live: Vec<u8> = members
        .iter()
        .copied()
        .filter(|replica| !crashed.contains(replica))
        .collect();
    assert!(
        wait_without_a_view(
            &mut sim,
            &live,
            first_view,
            "survivors short of the election quorum"
        ),
        "no survivor tried to leave the view of the crashed primary: {}",
        describe(&sim)
    );

    sim.replica_restart(returning);
    live.push(returning);
    wait_without_a_view(
        &mut sim,
        &live,
        first_view,
        "survivors beside a fenced member",
    );
    for &replica in &live {
        assert_eq!(
            journaled(&sim, replica, acknowledged_op),
            Some(checksum),
            "replica {replica} lost the acknowledged send while the group waited"
        );
    }

    for &replica in crashed.iter().filter(|&&replica| replica != returning) {
        sim.replica_restart(replica);
    }
    let (_, new_primary) = step_until(
        &mut sim,
        "every member is up and the group never started a view",
        |sim| settled(sim, &members).filter(|(view, _)| *view > first_view),
    );
    for &replica in &members {
        assert_eq!(
            journaled(&sim, replica, acknowledged_op),
            Some(checksum),
            "replica {replica} lost the acknowledged send"
        );
    }
    let new_op = commit_send(&mut sim, &client, new_primary, "after-the-election");
    step_until(
        &mut sim,
        "a member never applied the send after the election",
        |sim| committed(sim, &members, new_op).then_some(()),
    );
    let reference = journaled_checksums(&sim, new_primary, new_op);
    for &replica in &members {
        assert_eq!(
            journaled_checksums(&sim, replica, new_op),
            reference,
            "replica {replica} journals another history than primary {new_primary}"
        );
    }
}

/// Steps [`BLOCKED_STEPS`] and asserts that no member of `live` commits a send or
/// starts a view past `first_view`. Returns whether one of them tried to leave it.
fn wait_without_a_view(sim: &mut Simulator, live: &[u8], first_view: u32, who: &str) -> bool {
    let mut tried = false;
    for _ in 0..BLOCKED_STEPS {
        let replies = sim.step();
        assert!(
            replies
                .iter()
                .all(|reply| reply.header().status != 0 || setup_reply_is_transient(reply)),
            "{who} committed a send"
        );
        for &replica in live {
            let state = state(sim, replica).expect("every live member hosts the group");
            assert!(
                state.status != Status::Normal || state.view == first_view,
                "{who}: {} of {} members started view {}",
                live.len(),
                sim.replica_count,
                state.view
            );
            // A vote to leave the view, or a later view, shows an attempted election.
            tried |= sim.replicas[usize::from(replica)]
                .partition_shard(namespace())
                .plane
                .partitions()
                .peek_by_ns(&namespace())
                .is_some_and(|partition| {
                    let consensus = partition.consensus();
                    consensus.view() > first_view || consensus.votes_to_leave_view()
                });
        }
    }
    tried
}

fn lose_power_after_the_reply(durability: Durability) {
    let (mut sim, client, _) = fresh_group(ACKER_SEED, 3, durability);

    // The commit is withheld from the acker too, so only its WAL can keep the send.
    isolate_absent(&mut sim, true);
    set_link_drops(&mut sim, OLD_PRIMARY, HOLDER, Some(is_group_commit));
    let op = commit_send(&mut sim, &client, OLD_PRIMARY, ACKNOWLEDGED);
    let checksum =
        journaled(&sim, OLD_PRIMARY, op).expect("the primary journals the acknowledged send");
    assert_eq!(
        journaled(&sim, HOLDER, op),
        Some(checksum),
        "{durability:?}: the acker does not journal the send"
    );
    assert!(
        state(&sim, HOLDER).is_some_and(|state| state.commit_min < op),
        "{durability:?}: the acker applied the send before the power loss"
    );
    assert_eq!(journaled(&sim, ABSENT, op), None);

    for holder in [OLD_PRIMARY, HOLDER] {
        sim.replica_crash(holder);
    }
    for holder in [OLD_PRIMARY, HOLDER] {
        sim.replica_restart(holder);
        set_link_drops(&mut sim, holder, ABSENT, None);
        set_link_drops(&mut sim, ABSENT, holder, None);
    }
    set_link_drops(&mut sim, OLD_PRIMARY, HOLDER, None);
    let kept = |sim: &Simulator, replica: u8| {
        sim.partition_journaled_headers(usize::from(replica), namespace(), op..=op)
            .expect("a restarted holder hosts the group")
            .get(&op)
            .map(|header| header.checksum)
    };
    match durability {
        Durability::Replicated => assert_eq!(
            [kept(&sim, OLD_PRIMARY), kept(&sim, HOLDER)],
            [None, None],
            "replicated acknowledges before the write is durable, so this power loss takes the send"
        ),
        Durability::Persisted => {
            assert_eq!(
                kept(&sim, HOLDER),
                Some(checksum),
                "persisted acknowledges only a durable write, so the acker keeps the send"
            );
            step_until(
                &mut sim,
                "the group never committed the send again",
                |sim| {
                    (settled(sim, &THREE_MEMBERS).is_some() && committed(sim, &THREE_MEMBERS, op))
                        .then_some(())
                },
            );
            for replica in THREE_MEMBERS {
                assert_eq!(
                    journaled(&sim, replica, op),
                    Some(checksum),
                    "replica {replica} holds another prepare at op {op}"
                );
                assert_eq!(
                    polled(&mut sim, replica, namespace()),
                    vec![(0, ACKNOWLEDGED.to_owned())],
                    "replica {replica} does not serve the acknowledged send"
                );
            }
        }
    }
}

/// A fresh group of `replicas` members at `durability`, once replica 0 leads its first view.
fn fresh_group(seed: u64, replicas: u8, durability: Durability) -> (Simulator, SimClient, u32) {
    let members: Vec<u8> = (0..replicas).collect();
    let (mut sim, client) = sized_cluster(seed, replicas, 1);
    sim.set_partition_durability(namespace(), durability);
    sim.init_partition(namespace());
    sim.register_client_with_primary(&client);
    let (first_view, _) = step_until(&mut sim, "the fresh group never elected replica 0", |sim| {
        settled(sim, &members).filter(|(_, primary)| *primary == OLD_PRIMARY)
    });
    (sim, client, first_view)
}

/// Sends `payload` to `replica` until it answers with something other than a
/// transient refusal, asserts that it committed, and returns its op.
fn commit_send(sim: &mut Simulator, client: &SimClient, replica: u8, payload: &str) -> u64 {
    let mut steps = 0..SETTLE_STEPS;
    loop {
        sim.discover_partition_contexts(client);
        let request = client.send_messages(namespace(), &[Bytes::from(payload.to_owned())]);
        let request_id = request.header().request;
        sim.submit_request(client.client_id(), replica, request.into_generic());
        let reply = steps
            .by_ref()
            .find_map(|_| {
                sim.step()
                    .into_iter()
                    .find(|reply| reply.header().request == request_id)
            })
            .unwrap_or_else(|| {
                panic!(
                    "replica {replica} never answered {payload}: {}",
                    describe(sim)
                )
            });
        if !setup_reply_is_transient(&reply) {
            assert_eq!(
                reply.header().status,
                0,
                "replica {replica} refused {payload}"
            );
            return reply.header().commit;
        }
    }
}

/// Creates stream `name` through the old primary and returns its metadata op.
fn create_stream(sim: &mut Simulator, client: &SimClient, name: &str) -> u64 {
    let request = client.create_stream(name);
    let reply = submit_and_wait_for_reply(sim, client.client_id(), OLD_PRIMARY, request);
    assert_eq!(
        result_code(reply.body()),
        Some(0),
        "the group refused {name}"
    );
    sim.metadata_consensus(usize::from(OLD_PRIMARY))
        .expect("the primary hosts the metadata plane")
        .sequencer()
        .current_sequence()
}

/// Steps until `reached` yields a value, or panics with every group after [`SETTLE_STEPS`].
fn step_until<T>(sim: &mut Simulator, what: &str, reached: impl Fn(&Simulator) -> Option<T>) -> T {
    for _ in 0..SETTLE_STEPS {
        sim.step();
        if let Some(value) = reached(sim) {
            return value;
        }
    }
    panic!("{what}: {}", describe(sim));
}

/// The view and primary when every one of `members` is normal in the same view.
fn settled(sim: &Simulator, members: &[u8]) -> Option<(u32, u8)> {
    let states = members
        .iter()
        .map(|&replica| state(sim, replica))
        .collect::<Option<Vec<_>>>()?;
    let view = states.first()?.view;
    if !states
        .iter()
        .all(|state| state.status == Status::Normal && state.view == view)
    {
        return None;
    }
    members
        .iter()
        .zip(&states)
        .find(|(_, state)| state.is_primary)
        .map(|(&replica, _)| (view, replica))
}

fn committed(sim: &Simulator, members: &[u8], op: u64) -> bool {
    members
        .iter()
        .all(|&replica| state(sim, replica).is_some_and(|state| state.commit_min >= op))
}

fn state(sim: &Simulator, replica: u8) -> Option<PartitionConsensusState> {
    sim.partition_consensus_state(usize::from(replica), namespace())
}

/// The checksum of the prepare `replica` journals at `op`.
fn journaled(sim: &Simulator, replica: u8, op: u64) -> Option<u128> {
    sim.partition_journaled_header(usize::from(replica), namespace(), op)
        .map(|header| header.checksum)
}

fn journaled_checksums(sim: &Simulator, replica: u8, through_op: u64) -> Vec<(u64, u128)> {
    sim.partition_journaled_headers(usize::from(replica), namespace(), 1..=through_op)
        .expect("the replica hosts the group")
        .into_iter()
        .map(|(op, header)| (op, header.checksum))
        .collect()
}

fn describe(sim: &Simulator) -> String {
    format!(
        "{:?}",
        (0..sim.replica_count)
            .map(|replica| (replica, sim.is_crashed(replica), state(sim, replica)))
            .collect::<Vec<_>>()
    )
}

fn assert_unanswered(replies: &[Message<ReplyHeader>], request_id: u64) {
    assert!(
        replies
            .iter()
            .all(|reply| reply.header().request != request_id),
        "request {request_id} was answered before any quorum acknowledged it"
    );
}

/// Cut or restore the group's prepares to `ABSENT` and its repair requests to the others.
fn isolate_absent(sim: &mut Simulator, isolated: bool) {
    for holder in [OLD_PRIMARY, HOLDER] {
        set_link_drops(sim, holder, ABSENT, isolated.then_some(is_group_prepare));
        set_link_drops(
            sim,
            ABSENT,
            holder,
            isolated.then_some(is_group_repair_request),
        );
    }
}

fn is_metadata_prepare(packet: &Packet) -> bool {
    prepare_for(packet, METADATA_GROUP).is_some()
}

fn is_metadata_repair_request(packet: &Packet) -> bool {
    is_request_prepares_for(packet, METADATA_GROUP)
}

/// Cut or restore every link between the old primary and the other members.
fn set_primary_links(sim: &mut Simulator, enabled: bool) {
    for peer in [HOLDER, ABSENT] {
        for (from, to) in [(OLD_PRIMARY, peer), (peer, OLD_PRIMARY)] {
            sim.network
                .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), enabled);
        }
    }
}

fn metadata_committed(sim: &Simulator, members: &[u8], op: u64) -> bool {
    members.iter().all(|&replica| {
        sim.metadata_consensus(usize::from(replica))
            .is_some_and(|consensus| consensus.commit_min() >= op)
    })
}

fn metadata_journaled(sim: &Simulator, replica: u8, op: u64) -> Option<u128> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .header(usize::try_from(op).expect("op fits usize"))
        .map(|header| header.checksum)
}

fn is_group_commit(packet: &Packet) -> bool {
    is_commit_for(packet, namespace().inner())
}

/// Make the candidate of the next view vote to leave `view` and then withdraw,
/// while the third voter counts that vote, enters the next view and sends its
/// `DoViewChange`, which the network holds.
fn hold_a_vote_for_the_next_view(sim: &mut Simulator, view: u32) {
    for peer in [OLD_PRIMARY, HOLDER] {
        set_link_drops(sim, ABSENT, peer, Some(hold_metadata_votes));
    }
    for backup in [HOLDER, ABSENT] {
        let probe = metadata_primary_probe(sim, view);
        sim.network.submit(
            ProcessId::Replica(OLD_PRIMARY),
            ProcessId::Replica(backup),
            probe,
        );
    }
    step_until(sim, "the third voter never voted in the next view", |sim| {
        (metadata_view(sim, ABSENT) == view + 1 && HELD_VOTES.with_borrow(|held| !held.is_empty()))
            .then_some(())
    });
    step_until(
        sim,
        "the candidate never followed its primary again",
        |sim| {
            sim.metadata_consensus(usize::from(HOLDER))
                .is_some_and(|consensus| {
                    consensus.status() == Status::Normal
                        && consensus.view() == view
                        && !consensus.votes_to_leave_view()
                })
                .then_some(())
        },
    );
}

/// A late copy of the metadata probe the primary of `view` sends after a
/// restart in that view. Each backup that hears it votes to leave the view.
fn metadata_primary_probe(sim: &Simulator, view: u32) -> Message<GenericHeader> {
    let consensus = sim
        .metadata_consensus(usize::from(OLD_PRIMARY))
        .expect("the primary hosts the metadata plane");
    Message::<RequestStartViewHeader>::new(size_of::<RequestStartViewHeader>())
        .transmute_header(|_, header: &mut RequestStartViewHeader| {
            header.command = Command::RequestStartView;
            header.cluster = consensus.cluster();
            header.replica = OLD_PRIMARY;
            header.view = view;
            header.group = METADATA_GROUP;
            header.incarnation = consensus.incarnation();
            header.size =
                u32::try_from(size_of::<RequestStartViewHeader>()).expect("header size fits u32");
            header.seal();
        })
        .into_generic()
}

/// Drop every frame, keeping each metadata `DoViewChange` addressed to the next
/// view's candidate for a later delivery.
fn hold_metadata_votes(packet: &Packet) -> bool {
    if packet.to == ProcessId::Replica(HOLDER)
        && packet.message.header().command == Command::DoViewChange
    {
        let header: &DoViewChangeHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<DoViewChangeHeader>()],
        );
        if header.group == METADATA_GROUP {
            HELD_VOTES.with_borrow_mut(|held| held.push(packet.message.deep_copy()));
        }
    }
    true
}

fn is_metadata_commit(packet: &Packet) -> bool {
    is_commit_for(packet, METADATA_GROUP)
}

fn metadata_view(sim: &Simulator, replica: u8) -> u32 {
    sim.metadata_consensus(usize::from(replica))
        .expect("the replica hosts the metadata plane")
        .view()
}

fn withhold_group_prepare_ok(packet: &Packet) -> bool {
    if packet.message.header().command != Command::PrepareOk {
        return false;
    }
    let header: &PrepareOkHeader =
        bytemuck::checked::from_bytes(&packet.message.as_slice()[..size_of::<PrepareOkHeader>()]);
    if header.group != namespace().inner() {
        return false;
    }
    WITHHELD_ACK_OP.with(|withheld| withheld.set(withheld.get().max(header.op)));
    true
}
