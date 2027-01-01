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

//! A committed, client-acknowledged op must survive a view change even when
//! the replica that becomes primary is the one missing it.
//!
//! Without the sender's log suffix on the `DoViewChange`, the new primary adopts
//! the winner's op NUMBER, rebuilds its pipeline from its OWN journal, hits the
//! hole and truncates the range as "decided lost", discarding an op journaled on a
//! quorum and already replied to. The next client op reuses that number and
//! collides with the stale entry on the up-to-date backup.
//!
//! The hole is punched at the commit point, so the regression is caught by "the op
//! came back" rather than "the head did not regress": with nothing uncommitted
//! there is no pipeline rebuild to truncate. The `dvc_merge` unit tests cover the
//! sequencer-truncation path directly.

use super::*;
use crate::executor::yield_once;
use crate::partition_repair_driver_tests::cluster;
use crate::unservable_op_view_change_tests::set_link_drops;
use consensus::{Sequencer, Status};
use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::requests::topics::CreateTopicWithAssignmentsRequest;
use iggy_binary_protocol::requests::users::login_register::RegisterRequest;
use journal::Journal;
use message_bus::MessageBus;

/// A client submit landing inside the new primary's view-start superblock
/// persist must not corrupt the pipeline.
///
/// `start_pending_view` flips the replica into a Normal primary
/// synchronously and defers the rebuild of the inherited uncommitted
/// suffix; the persist then suspends the pump. A register admitted in that
/// window used to mint the next op into the still-empty pipeline, and the
/// deferred rebuild panicked pushing the inherited op beneath it
/// ("sequence must be sequential"); the same empty pipeline also blinded
/// the register dedup, admitting an inherited in-flight register twice.
/// The suspension is real on disk-backed stores (an fsync) and is restored
/// here with `set_yield_writes`.
#[test]
fn given_a_register_inside_the_view_start_persist_when_the_pipeline_rebuilds_should_commit_once() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let settled_client: u128 = 1;
    let straggler_client: u128 = 2;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 2,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        [settled_client, straggler_client].into_iter(),
        network_opts,
    );

    let client = SimClient::new(settled_client);
    sim.register_client_with_primary(&client);
    for _ in 0..100 {
        sim.step();
    }
    let (baseline_head, baseline_commit) = metadata_progress(&sim, 1);
    assert_eq!(
        baseline_head, baseline_commit,
        "the cluster must be quiescent before the straggler is staged"
    );

    // Stage the inherited suffix: the straggler's register reaches the
    // next primary's journal, then the old primary dies before the commit
    // makes it back.
    let straggler = SimClient::new(straggler_client);
    let registration = RegisterRequest::decode_from(straggler.register().body())
        .expect("registration carries a verified account and verifier");
    sim.submit_request(straggler_client, 0, straggler.register().into_generic());
    let mut staged = None;
    for _ in 0..200 {
        sim.step();
        let (head, commit_max) = metadata_progress(&sim, 1);
        if head > baseline_head && commit_max < head {
            staged = Some(head);
            break;
        }
    }
    let staged =
        staged.expect("the register must reach the next primary's journal before it commits");

    // Both survivors' next persists suspend once, opening the window a
    // real fsync has.
    sim.replicas[1].superblock.set_yield_writes();
    sim.replicas[2].superblock.set_yield_writes();
    sim.replica_crash(0);

    // The straggler's retry loop, as the server runs it: `dispatch` spawns
    // the in-process submit on its own task, which is what can interleave
    // with the parked pump. The sim's wire path processes requests inside
    // the pump itself, so the window is only reachable from a spawned
    // task. A plain once-per-step retry is never ready inside the drain
    // where the pump flips to primary and suspends on the persist, so
    // each tick wake spends a small budget of yield-separated attempts:
    // the yields land the retry between the pump's polls, one of which is
    // the suspended view-start persist.
    let registered = std::rc::Rc::new(std::cell::Cell::new(false));
    let submit_shard = std::rc::Rc::clone(&sim.replicas[1].shards[0]);
    let submit_flag = std::rc::Rc::clone(&registered);
    sim.executor.spawn(async move {
        loop {
            for _ in 0..32 {
                match submit_shard
                    .plane
                    .metadata()
                    .submit_register_in_process(straggler_client, 0, registration)
                    .await
                {
                    Ok(_) => {
                        submit_flag.set(true);
                        return;
                    }
                    Err(error) if error.is_transient() => yield_once().await,
                    Err(_) => return,
                }
            }
            submit_shard
                .bus
                .sleep(std::time::Duration::from_millis(10))
                .await;
        }
    });

    for _ in 0..1500 {
        sim.step();
        if registered.get() {
            break;
        }
    }
    assert!(
        registered.get(),
        "the straggler's login must complete after the failover"
    );

    let primary = (1..replica_count)
        .find(|&replica| is_new_metadata_primary(&sim, replica))
        .expect("a metadata primary must be elected after the old one crashes");
    let (_, commit_max) = metadata_progress(&sim, primary);
    assert!(
        commit_max >= staged,
        "the inherited op ({staged}) must commit under the new primary \
         (commit_max = {commit_max})"
    );
}

/// Whether a replica's shard-0 metadata consensus is a settled primary in a
/// view past the one that crashed.
fn is_new_metadata_primary(sim: &Simulator, replica: u8) -> bool {
    sim.replicas[replica as usize].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .is_some_and(|consensus| {
            consensus.view() > 0 && consensus.status() == Status::Normal && consensus.is_primary()
        })
}

/// `(head op, commit_max)` of a replica's shard-0 metadata consensus.
fn metadata_progress(sim: &Simulator, replica: u8) -> (u64, u64) {
    let consensus = sim.replicas[replica as usize].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 owns metadata consensus");
    (
        consensus.sequencer().current_sequence(),
        consensus.commit_max(),
    )
}

/// Whether a replica's metadata journal holds `op`.
fn metadata_holds(sim: &Simulator, replica: u8, op: u64) -> bool {
    let journal = sim.replicas[replica as usize].shards[0]
        .plane
        .metadata()
        .journal
        .as_ref()
        .expect("shard 0 owns the metadata journal");
    let slot = usize::try_from(op).expect("op fits usize");
    Journal::header(journal.as_ref(), slot).is_some()
}

/// Drop `op` from a replica's metadata journal, leaving a hole.
fn metadata_forget(sim: &Simulator, replica: u8, op: u64) -> bool {
    sim.replicas[replica as usize].shards[0]
        .plane
        .metadata()
        .journal
        .as_ref()
        .expect("shard 0 owns the metadata journal")
        .forget_op(op)
}

#[test]
fn given_committed_op_missing_on_next_primary_when_primary_crashes_should_survive_view_change() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);

    // Commit some metadata ops so there is a log to lose. Registering binds
    // a session, and seeding a stream/topic/partition commits several more.
    sim.register_client_with_primary(&client);
    sim.seed_stream_topic_partition(IggyNamespace::new(1, 1, 0));
    for _ in 0..200 {
        sim.step();
    }

    // Replica 0 is primary for view 0, so replica 1 is primary-elect for view 1
    // (view % replica_count): the replica whose hole decides the outcome.
    let next_primary: u8 = 1;
    let (_, committed) = metadata_progress(&sim, next_primary);
    assert!(
        committed > 0,
        "the test needs committed metadata ops to be able to lose one"
    );

    // Every replica must hold the op: the point is that it IS recoverable, and
    // only the incoming primary lacks it.
    for replica in 0..replica_count {
        assert!(
            metadata_holds(&sim, replica, committed),
            "replica {replica} must hold op {committed} before the hole is punched"
        );
    }

    // Punch the hole: the incoming primary forgets an op its peers still hold.
    assert!(
        metadata_forget(&sim, next_primary, committed),
        "op {committed} must have been present to forget"
    );

    sim.replica_crash(0);
    for _ in 0..1500 {
        sim.step();
    }

    // A primary must emerge among the survivors.
    let primary = (1..replica_count)
        .find(|&replica| is_new_metadata_primary(&sim, replica))
        .expect("a metadata primary must be elected after the old one crashes");

    let (head, commit_max) = metadata_progress(&sim, primary);

    // The committed op must not have been discarded.
    assert!(
        head >= committed,
        "the new primary's head ({head}) regressed below the committed op ({committed}); \
         a committed, acknowledged op was discarded by the view change"
    );
    assert!(
        commit_max >= committed,
        "commit_max ({commit_max}) regressed below the committed op ({committed})"
    );

    // And back in the new primary's journal: the view change repaired the hole
    // from a peer that offered the body, rather than declaring the op lost.
    assert!(
        metadata_holds(&sim, primary, committed),
        "op {committed} must be repaired back into the new primary's journal"
    );
}

thread_local! {
    /// The primary's first `StartView` to the prober. A link hook is a bare `fn`
    /// and cannot capture.
    static PROBE_ANSWER: RefCell<Option<Message<GenericHeader>>> = const { RefCell::new(None) };
}

/// Keep a copy of the probe answer and let the original through. No partition
/// group exists in the test that installs it, so every `StartView` is metadata.
fn copy_probe_answer(packet: &packet::Packet) -> bool {
    if packet.message.header().command == Command::StartView {
        PROBE_ANSWER.with_borrow_mut(|answer| {
            answer.get_or_insert_with(|| packet.message.deep_copy());
        });
    }
    false
}

/// A probe answer delivered twice must not take back what the prober acked in
/// between: re-adopting the copy drops its head, and the plane truncates above
/// it. With the other backup down, the prober holds the only copy of the op
/// besides the primary, so the next view would lose an op the client saw commit.
/// When the primary then dies, the other backup restarts fenced and no view
/// starts until the primary returns. The view that starts then keeps the op.
#[test]
fn given_a_prober_that_acked_past_its_probe_answer_when_the_primary_dies_should_wait_for_it_and_keep_the_op()
 {
    const PRIMARY: u8 = 0;
    const OTHER_BACKUP: u8 = 1;
    const PROBER: u8 = 2;
    const STEPS_MAX: usize = 5_000;
    const LATE_DELIVERY_STEPS: usize = 50;

    let replica_count: u8 = 3;
    // Seed 0 is the network default.
    let (mut sim, client) = cluster(0);
    let client_id = client.client_id();
    sim.register_client_with_primary(&client);

    // The prober restarts and probes, and a copy of the primary's answer is kept
    // for a second, late delivery.
    set_link_drops(&mut sim, PRIMARY, PROBER, Some(copy_probe_answer));
    sim.replica_crash(PROBER);
    sim.replica_restart(PROBER);
    for _ in 0..STEPS_MAX {
        sim.step();
        if metadata_status(&sim, PROBER) == Status::Normal {
            break;
        }
    }
    assert_eq!(
        metadata_status(&sim, PROBER),
        Status::Normal,
        "the prober must adopt the primary's answer"
    );
    set_link_drops(&mut sim, PRIMARY, PROBER, None);
    let answer = PROBE_ANSWER
        .take()
        .expect("the primary must have answered the probe");
    let (answered_head, answered_commit) = metadata_progress(&sim, PROBER);
    assert_eq!(
        answered_head, answered_commit,
        "the answer must find the cluster idle, so its head is the prober's commit point"
    );

    // The next op commits on the prober's ack alone, and with commit heartbeats
    // withheld the prober still takes the answer's head as the commit point.
    sim.replica_crash(OTHER_BACKUP);
    sim.network
        .link_filter_mut(ProcessId::Replica(PRIMARY), ProcessId::Replica(PROBER))
        .remove(Command::Commit);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        client_id,
        PRIMARY,
        client.create_stream("acked-by-the-prober"),
    );
    assert_eq!(reply.header().status, 0);
    let acked_op = answered_head + 1;
    assert_eq!(metadata_progress(&sim, PRIMARY).1, acked_op);
    assert_eq!(metadata_progress(&sim, PROBER), (acked_op, answered_head));

    // The kept copy, delayed in the network until now.
    sim.network.submit(
        ProcessId::Replica(PRIMARY),
        ProcessId::Replica(PROBER),
        answer,
    );
    for _ in 0..LATE_DELIVERY_STEPS {
        sim.step();
    }
    assert_eq!(
        metadata_progress(&sim, PROBER).0,
        acked_op,
        "the late answer moved the prober's head back below an op it acked"
    );
    assert!(
        metadata_holds(&sim, PROBER, acked_op),
        "the late answer truncated op {acked_op} from the prober's journal"
    );

    // The primary dies before the other backup ever saw the op.
    sim.replica_crash(PRIMARY);
    sim.replica_restart(OTHER_BACKUP);
    for _ in 0..STEPS_MAX {
        sim.step();
        assert!(
            (1..replica_count).all(|replica| !is_new_metadata_primary(&sim, replica)),
            "a view started while the primary was down"
        );
        assert!(
            metadata_holds(&sim, PROBER, acked_op),
            "op {acked_op} left the prober while the primary was down"
        );
    }
    sim.replica_restart(PRIMARY);
    sim.network.heal();
    let primary =
        step_until_committed_under_a_new_primary(&mut sim, replica_count, acked_op, STEPS_MAX);
    let primary = primary.expect("a metadata primary must be elected once the old one returns");
    assert!(
        metadata_progress(&sim, primary).1 >= acked_op,
        "the next view lost op {acked_op}, which the client saw commit"
    );
    for replica in 0..replica_count {
        assert!(
            metadata_progress(&sim, replica).1 >= acked_op
                && metadata_holds(&sim, replica, acked_op),
            "replica {replica} does not hold op {acked_op} committed"
        );
    }
}

/// Steps until a replica is a new metadata primary and every replica
/// commits `op`, for at most `steps`. The new primary of the last step, if
/// any.
fn step_until_committed_under_a_new_primary(
    sim: &mut Simulator,
    replica_count: u8,
    op: u64,
    steps: usize,
) -> Option<u8> {
    let mut primary = None;
    for _ in 0..steps {
        sim.step();
        primary = (0..replica_count).find(|&replica| is_new_metadata_primary(sim, replica));
        if primary.is_some()
            && (0..replica_count).all(|replica| metadata_progress(sim, replica).1 >= op)
        {
            break;
        }
    }
    primary
}

fn metadata_status(sim: &Simulator, replica: u8) -> Status {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 owns metadata consensus")
        .status()
}

/// The metadata primary admits a create that both backups journal, then
/// crashes before any ack reaches it, so its client has no reply. The
/// survivors elect a primary that inherits the create uncommitted. Until it
/// commits, that primary has not applied its view and has no readiness for
/// it, so it refuses another create rather than presume the crashed node
/// ready. The inherited create must commit once, with the assignments the
/// crashed primary persisted, and the other create must lead only on the
/// survivors.
#[test]
fn given_an_inherited_create_when_the_new_primary_admits_another_should_count_and_commit_it_once() {
    const STREAM: &str = "inherited-placement";
    const INHERITED_TOPIC: &str = "inherited";
    const ADMITTED_TOPIC: &str = "admitted";
    const INHERITOR: u128 = 1;
    const ADMITTER: u128 = 2;
    const OLD_PRIMARY: u8 = 0;
    const INHERITED_PARTITIONS: u32 = 1;
    const ADMITTED_PARTITIONS: u32 = 3;
    // Nothing is placed before the inherited create, so it takes replica 0.
    const INHERITED_VIEWS: [u32; 1] = [0];
    // Replica 0 crashed, so only the survivors lead, alternating.
    const ADMITTED_VIEWS: [u32; 3] = [1, 2, 1];
    const PREPARE_STEPS: usize = 200;
    const ELECTION_STEPS: usize = 5_000;
    const ADMISSION_STEPS: usize = 2_000;
    const COMMIT_STEPS: usize = 5_000;

    let replica_count: u8 = 3;
    let (mut sim, [inheritor, admitter]) =
        registered_clients(0, replica_count, [INHERITOR, ADMITTER], 2);
    let created = super::tests::submit_and_wait_for_reply(
        &mut sim,
        INHERITOR,
        OLD_PRIMARY,
        inheritor.create_stream(STREAM),
    );
    assert_stream_committed(&created);

    // No ack reaches the old primary or passes between the survivors, so the
    // create stays uncommitted through the election and after it.
    set_prepare_ok_deliveries(&mut sim, &[(1, 0), (2, 0), (1, 2), (2, 1)], false);
    let committed = metadata_progress(&sim, OLD_PRIMARY).1;
    let inherited_create = inheritor.create_topic(STREAM, INHERITED_TOPIC, INHERITED_PARTITIONS);
    let inherited_request = inherited_create.header().request;
    sim.submit_request(
        INHERITOR,
        OLD_PRIMARY,
        inherited_create.deep_copy().into_generic(),
    );
    let (inherited_op, inherited_assignments) = (0..PREPARE_STEPS)
        .find_map(|_| {
            assert_inherited_unanswered(&sim.step(), INHERITOR);
            journaled_once_on_both_backups(&sim, INHERITOR, inherited_request)
        })
        .expect("both backups must journal the create");
    assert_eq!(initial_views(&inherited_assignments), INHERITED_VIEWS);
    assert_old_primary_held_back(&sim, OLD_PRIMARY, committed);

    sim.replica_crash(OLD_PRIMARY);
    let leader = (0..ELECTION_STEPS)
        .find_map(|_| {
            assert_inherited_unanswered(&sim.step(), INHERITOR);
            (1..replica_count).find(|&replica| is_new_metadata_primary(&sim, replica))
        })
        .expect("the survivors must elect a metadata primary");
    assert_inherited_uncommitted(&sim, leader, inherited_op);

    let admitted_create = admitter.create_topic(STREAM, ADMITTED_TOPIC, ADMITTED_PARTITIONS);
    let admitted_request = admitted_create.header().request;
    sim.submit_request(ADMITTER, leader, admitted_create.deep_copy().into_generic());
    let refused = step_until_reply_to(&mut sim, ADMITTER, ADMISSION_STEPS)
        .expect("the new primary must answer the second create");
    assert_refused_unprepared(
        &sim,
        &refused,
        leader,
        ADMITTER,
        admitted_request,
        inherited_op,
    );

    set_prepare_ok_deliveries(&mut sim, &[(1, 2), (2, 1)], true);
    let reply = resubmit_until_answered(&mut sim, ADMITTER, leader, &admitted_create, COMMIT_STEPS)
        .expect("the second create must commit once the survivors ack");
    assert_admitted_after(&reply, inherited_op);
    let admitted_op = reply.header().op;
    let [(journaled_op, admitted_assignments)] =
        <[_; 1]>::try_from(journaled_creates(&sim, leader, ADMITTER, admitted_request))
            .expect("the leader must journal the second create once");
    assert_eq!(journaled_op, admitted_op);
    assert_eq!(
        initial_views(&admitted_assignments),
        ADMITTED_VIEWS,
        "the crashed primary must lead none of the second create's partitions"
    );

    // Commits are ordered, so the inherited create committed before the
    // second one. Its retry must get that commit back, not apply again.
    sim.submit_request(INHERITOR, leader, inherited_create.into_generic());
    let retried = step_until_reply_to(&mut sim, INHERITOR, COMMIT_STEPS)
        .expect("the retried create must be answered");
    assert_retry_returns_the_inherited_commit(
        &sim,
        &retried,
        leader,
        INHERITOR,
        inherited_request,
        inherited_op,
        &inherited_assignments,
    );

    let expected = vec![
        (ADMITTED_TOPIC.to_string(), admitted_assignments),
        (INHERITED_TOPIC.to_string(), inherited_assignments),
    ];
    for replica in 1..replica_count {
        let applied = step_until_applied(&mut sim, replica, admitted_op, COMMIT_STEPS);
        assert_applied_both_creates(&sim, replica, applied, STREAM, &expected);
    }
}

/// The stream create that `created` answers committed.
fn assert_stream_committed(created: &Message<ReplyHeader>) {
    assert_eq!(
        iggy_binary_protocol::result_code(created.body()),
        Some(0),
        "the stream must commit before the creates race"
    );
}

/// `old_primary` committed nothing past `committed`.
fn assert_old_primary_held_back(sim: &Simulator, old_primary: u8, committed: u64) {
    assert_eq!(
        metadata_progress(sim, old_primary).1,
        committed,
        "the old primary must not commit the create without acks"
    );
}

/// `reply` commits the second create, at an op past `inherited_op`.
fn assert_admitted_after(reply: &Message<ReplyHeader>, inherited_op: u64) {
    assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    assert!(
        reply.header().op > inherited_op,
        "the second create must be admitted after the inherited one commits"
    );
}

/// `replica` applied both creates, `applied`, and holds `expected` in
/// `stream`, each create once.
fn assert_applied_both_creates(
    sim: &Simulator,
    replica: u8,
    applied: bool,
    stream: &str,
    expected: &[(String, Vec<(u64, u32)>)],
) {
    assert!(applied, "replica {replica} must apply both creates");
    assert_eq!(
        committed_topics(sim, replica, stream),
        expected,
        "replica {replica} must hold each create once, with its persisted assignments"
    );
}

/// None of `replies` reaches `client`, whose create has not committed yet.
fn assert_inherited_unanswered(replies: &[Message<ReplyHeader>], client: u128) {
    assert!(
        replies.iter().all(|reply| reply.header().client != client),
        "the inherited create must not be answered before it commits"
    );
}

/// `leader` holds the inherited create at `inherited_op` in its log but has
/// not committed it.
fn assert_inherited_uncommitted(sim: &Simulator, leader: u8, inherited_op: u64) {
    let (head, commit_max) = metadata_progress(sim, leader);
    assert!(
        head >= inherited_op && commit_max < inherited_op,
        "the new primary must inherit op {inherited_op} uncommitted \
         (head {head}, commit {commit_max})"
    );
}

/// `leader` refused the create `request` of `client` with `refused`, before
/// preparing it, while the inherited create at `inherited_op` still pends.
fn assert_refused_unprepared(
    sim: &Simulator,
    refused: &Message<ReplyHeader>,
    leader: u8,
    client: u128,
    request: u64,
    inherited_op: u64,
) {
    assert!(
        setup_reply_is_transient(refused),
        "the new primary must refuse a create while it has no readiness for its view"
    );
    assert!(
        journaled_creates(sim, leader, client, request).is_empty(),
        "the refused create must not be prepared"
    );
    assert!(
        metadata_progress(sim, leader).1 < inherited_op,
        "the inherited create must still be pending when the second one is refused"
    );
}

/// `retried`, the retry of the create `request` of `client`, got back its
/// commit at `op`, and `leader` prepared that create once, with `assignments`.
fn assert_retry_returns_the_inherited_commit(
    sim: &Simulator,
    retried: &Message<ReplyHeader>,
    leader: u8,
    client: u128,
    request: u64,
    op: u64,
    assignments: &[(u64, u32)],
) {
    assert_eq!(
        (
            retried.header().op,
            iggy_binary_protocol::result_code(retried.body())
        ),
        (op, Some(0)),
        "the retry must return the inherited commit"
    );
    assert_eq!(
        journaled_creates(sim, leader, client, request),
        vec![(op, assignments.to_vec())],
        "the inherited create must be prepared once"
    );
}

/// A cluster of `replica_count` replicas with `clients`, `client_count` of
/// them, each registered with the metadata primary.
pub fn registered_clients<const N: usize>(
    seed: u64,
    replica_count: u8,
    clients: [u128; N],
    client_count: u8,
) -> (Simulator, [SimClient; N]) {
    clients_on(seed, replica_count, clients, client_count, false)
}

/// [`registered_clients`] on links that each deliver in send order.
pub fn ordered_registered_clients<const N: usize>(
    seed: u64,
    replica_count: u8,
    clients: [u128; N],
    client_count: u8,
) -> (Simulator, [SimClient; N]) {
    clients_on(seed, replica_count, clients, client_count, true)
}

fn clients_on<const N: usize>(
    seed: u64,
    replica_count: u8,
    clients: [u128; N],
    client_count: u8,
    ordered: bool,
) -> (Simulator, [SimClient; N]) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let mut sim = Simulator::new(
        usize::from(replica_count),
        clients.into_iter(),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count,
            seed,
            ordered,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let clients = clients.map(SimClient::new);
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    (sim, clients)
}

/// The initial view of each partition in `assignments`.
fn initial_views(assignments: &[(u64, u32)]) -> Vec<u32> {
    assignments.iter().map(|&(_, view)| view).collect()
}

/// The op and assignments of `client`'s create `request`, once both backups
/// journaled it exactly once and the same.
fn journaled_once_on_both_backups(
    sim: &Simulator,
    client: u128,
    request: u64,
) -> Option<(u64, Vec<(u64, u32)>)> {
    let on_backups = [1, 2].map(|backup| journaled_creates(sim, backup, client, request));
    (on_backups[0].len() == 1 && on_backups[0] == on_backups[1]).then(|| on_backups[0][0].clone())
}

/// Steps until a reply to `client` arrives, for at most `steps`. The first
/// such reply, if one came.
fn step_until_reply_to(
    sim: &mut Simulator,
    client: u128,
    steps: usize,
) -> Option<Message<ReplyHeader>> {
    (0..steps).find_map(|_| {
        sim.step()
            .into_iter()
            .find(|reply| reply.header().client == client)
    })
}

/// Resubmits `client`'s `create` to `leader` every 50 steps, starting now,
/// until a reply to it that is not a transient refusal arrives, for at most
/// `steps`. That reply, if one came.
fn resubmit_until_answered(
    sim: &mut Simulator,
    client: u128,
    leader: u8,
    create: &Message<RoutedRequestHeader>,
    steps: usize,
) -> Option<Message<ReplyHeader>> {
    const RESUBMIT_STEPS: usize = 50;
    let request = create.header().request;
    (0..steps).find_map(|step| {
        if step % RESUBMIT_STEPS == 0 {
            sim.submit_request(client, leader, create.deep_copy().into_generic());
        }
        sim.step().into_iter().find(|reply| {
            reply.header().client == client
                && reply.header().request == request
                && !setup_reply_is_transient(reply)
        })
    })
}

/// Steps until `replica` applies metadata op `op`, for at most `steps`.
/// Whether it did.
fn step_until_applied(sim: &mut Simulator, replica: u8, op: u64, steps: usize) -> bool {
    (0..steps).any(|_| {
        sim.step();
        sim.replicas[usize::from(replica)].shards[0]
            .plane
            .metadata()
            .applied_frontier()
            .get()
            >= op
    })
}

/// Sets `PrepareOk` delivery to `deliver` on each `(from, to)` link, in order.
fn set_prepare_ok_deliveries(sim: &mut Simulator, links: &[(u8, u8)], deliver: bool) {
    for &(from, to) in links {
        set_prepare_ok_delivery(sim, from, to, deliver);
    }
}

fn set_prepare_ok_delivery(sim: &mut Simulator, from: u8, to: u8, deliver: bool) {
    let filter = sim
        .network
        .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(to));
    if deliver {
        filter.insert(Command::PrepareOk);
    } else {
        filter.remove(Command::PrepareOk);
    }
}

/// Each op a replica journaled for `client`'s create `request`, with its
/// partition assignments as `(consensus group, initial view)`.
fn journaled_creates(
    sim: &Simulator,
    replica: u8,
    client: u128,
    request: u64,
) -> Vec<(u64, Vec<(u64, u32)>)> {
    let journal: &SimJournal<MemStorage> = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .journal
        .as_ref()
        .expect("shard 0 owns the metadata journal");
    (1..=journal.last_op().unwrap_or(0))
        .filter_map(|op| {
            let header = *Journal::header(journal, usize::try_from(op).ok()?)?;
            if header.client != client || header.request != request {
                return None;
            }
            let prepare = futures::executor::block_on(journal.entry(&header))?;
            let create = CreateTopicWithAssignmentsRequest::decode_from(prepare.body())
                .expect("a journaled create carries its assignments");
            Some((
                header.op,
                create
                    .partitions
                    .iter()
                    .map(|assignment| (assignment.consensus_group_id, assignment.initial_view))
                    .collect(),
            ))
        })
        .collect()
}

/// Each topic a replica committed in `stream`, sorted by name, with its
/// partitions as `(consensus group, created view)`.
fn committed_topics(sim: &Simulator, replica: u8, stream: &str) -> Vec<(String, Vec<(u64, u32)>)> {
    let mut topics = sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|streams| {
            streams
                .items
                .iter()
                .filter(|(_, candidate)| &*candidate.name == stream)
                .flat_map(|(_, matched)| matched.topics.iter())
                .map(|(_, topic)| {
                    (
                        topic.name.to_string(),
                        topic
                            .partitions
                            .iter()
                            .map(|partition| (partition.consensus_group_id, partition.created_view))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>()
        });
    topics.sort();
    topics
}
