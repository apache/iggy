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

//! A `replicated` group must start a view once every replica has reported
//! and none of them can serve an op above the commit point.
//!
//! `replicated` acknowledges a prepare before its write is stable, so a
//! replica that restarts may lack ops it prepared, and its log is untrusted
//! until a view vouches for it. With fewer trusted logs than a view-change
//! quorum the merge takes every replica. An op that one of them names by its
//! header alone, and none holds, then has no source left: either the view
//! starts without it or the group never serves again.

use super::partition_repair_driver_tests::{cluster, is_request_prepares_for, prepare_for};
use super::*;
use bytes::Bytes;
use consensus::{Sequencer, Status};
use packet::Packet;

const SEED: u64 = 0x5EED_D15C;
/// Leads the first view and is down while the next view prepares the op. It
/// returns cut off from that view, so its log never leaves the first view.
const STALE: u8 = 0;
/// Leads the next view, prepares the op no backup receives, and loses it
/// with the unsynced tail of its WAL.
const OLD_PRIMARY: u8 = 1;
/// Learns the op from the `StartView` of that view and never gets its body.
const HEADER_HOLDER: u8 = 2;
const REPLICAS: [u8; 3] = [STALE, OLD_PRIMARY, HEADER_HOLDER];
/// Covers a heartbeat timeout, a full view probe and several view-change
/// rounds.
const SETTLE_STEPS: usize = 4_000;
/// One recovery probe of a fenced replica, inside the primary's quorum check.
const FENCED_PROBE_STEPS: usize = 150;
const PAYLOAD: &[u8] = b"sent-after-the-view-change";

/// The replica that starts the view once every replica has reported.
#[derive(Clone, Copy, Debug)]
enum Starter {
    /// Leads the view right after the lost one. It holds the header, so it
    /// must drop its own copy of the op.
    HeaderHolder,
    /// Leads the view after that one. The header holder is then a backup
    /// that must adopt a log shorter than its own.
    Stale,
}

#[test]
fn given_an_uncommitted_op_no_replica_can_serve_when_every_replica_returns_and_reports_should_start_a_view_and_commit_new_sends()
 {
    for starter in [Starter::HeaderHolder, Starter::Stale] {
        start_a_view_without_the_unservable_op(starter);
    }
}

#[test]
fn given_a_header_only_survivor_when_the_primary_crashes_should_commit_without_its_vote() {
    let ns = namespace();
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    sim.set_partition_durability(ns, iggy_common::Durability::Replicated);
    sim.seed_stream_topic_partition(ns);
    for replica in &sim.replicas {
        materialise_partition(replica, ns, sim.consumer_offsets_max);
    }
    step_until(&mut sim, "initial primary", |sim| {
        group(sim, 0).is_some_and(|group| group.is_primary && group.status == Status::Normal)
    });
    sim.discover_partition_contexts(&client);
    let committed = tests::submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        0,
        client.send_messages(ns, &[Bytes::from_static(b"committed")]),
    )
    .header()
    .commit;
    step_until(&mut sim, "all members applied the send", |sim| {
        every_group(sim, |group| group.commit_min == committed)
    });
    for backup in [1, 2] {
        set_link_drops(&mut sim, 0, backup, Some(is_group_prepare));
        set_link_drops(&mut sim, backup, 0, Some(is_group_repair_request));
    }
    sim.submit_request(
        client.client_id(),
        0,
        client
            .send_messages(ns, &[Bytes::from_static(b"uncommitted")])
            .into_generic(),
    );
    let lost_op = committed + 1;
    step_until(&mut sim, "primary prepared the uncommitted send", |sim| {
        sim.partition_journaled_header(0, ns, lost_op).is_some()
    });
    sim.replicas[1]
        .partition_shard(ns)
        .plane
        .partitions()
        .get_by_ns(&ns)
        .unwrap()
        .consensus()
        .begin_view_probe();
    step_until(&mut sim, "backup adopted the header", |sim| {
        group(sim, 1).is_some_and(|group| group.status == Status::Normal && group.head == lost_op)
    });
    assert!(sim.partition_journaled_header(1, ns, lost_op).is_none());
    assert_eq!(group(&sim, 2).unwrap().head, committed);
    sim.replica_crash(0);
    step_until(&mut sim, "the survivors elected a primary", |sim| {
        [1, 2].into_iter().any(|id| {
            group(sim, id).is_some_and(|group| {
                group.status == Status::Normal && group.is_primary && group.head == committed
            }) && admits_requests(sim, id)
        })
    });
    let primary = [1, 2]
        .into_iter()
        .find(|&id| group(&sim, id).unwrap().is_primary)
        .unwrap();
    sim.discover_partition_contexts(&client);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.send_messages(ns, &[Bytes::from_static(PAYLOAD)]),
    );
    assert_eq!(reply.header().status, 0);
    assert_eq!(reply.header().commit, lost_op);
}

fn start_a_view_without_the_unservable_op(starter: Starter) {
    let namespace = namespace();
    let (mut sim, client, first_view, committed_op) = commit_two_sends(namespace);

    // The stale replica misses the next view.
    sim.replica_crash(STALE);
    step_until(
        &mut sim,
        "the survivors never started the next view",
        |sim| {
            settled_above(sim, OLD_PRIMARY, first_view, true)
                && settled_above(sim, HEADER_HOLDER, first_view, false)
                && admits_requests(sim, OLD_PRIMARY)
        },
    );
    let lost_view = group(&sim, OLD_PRIMARY).unwrap().view;

    let unservable_op = committed_op + 1;
    let lost = journal_the_unservable_op(&mut sim, &client, namespace, unservable_op);

    // The backup restarts fenced and needs both peers to bound its view, so
    // it waits while the stale replica is down and the op stays uncommitted.
    sim.replica_crash(HEADER_HOLDER);
    sim.replica_restart(HEADER_HOLDER);
    for _ in 0..FENCED_PROBE_STEPS {
        sim.step();
        assert!(
            group(&sim, HEADER_HOLDER).is_some_and(|group| group.status != Status::Normal),
            "the backup rejoined without the stale replica: {:?}",
            groups(&sim)
        );
    }
    assert!(
        group(&sim, OLD_PRIMARY).is_some_and(|group| group.commit_min == committed_op),
        "the op must stay uncommitted while the backup waits: {:?}",
        groups(&sim)
    );

    adopt_the_header_only(&mut sim, namespace, lost_view, committed_op, unservable_op);
    let primary = restart_below_the_op(&mut sim, starter, committed_op, unservable_op);
    start_the_view_without_the_op(
        &mut sim,
        starter,
        primary,
        lost_view,
        committed_op,
        unservable_op,
    );

    sim.discover_partition_contexts(&client);
    let reply = tests::submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.send_messages(namespace, &[Bytes::from_static(PAYLOAD)]),
    );
    assert_eq!(reply.header().status, 0);
    assert_eq!(
        reply.header().commit,
        unservable_op,
        "{starter:?}: the new send must take the number of the op the view discarded"
    );
    step_until(&mut sim, "a replica never applied the new send", |sim| {
        every_group(sim, |group| group.commit_min == unservable_op)
    });

    assert_every_log_matches_the_primary(&sim, starter, namespace, primary, unservable_op, &lost);
}

/// A cluster whose fresh group elected the stale replica and applied two
/// sends on every replica. Also the group's first view and the op of the
/// second send.
fn commit_two_sends(namespace: IggyNamespace) -> (Simulator, SimClient, u32, u64) {
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    sim.set_partition_durability(namespace, iggy_common::Durability::Replicated);
    sim.seed_stream_topic_partition(namespace);
    for replica in &sim.replicas {
        materialise_partition(replica, namespace, sim.consumer_offsets_max);
    }
    step_until(&mut sim, "the fresh group never elected replica 0", |sim| {
        group(sim, STALE).is_some_and(|group| group.status == Status::Normal && group.is_primary)
    });
    let first_view = group(&sim, STALE).unwrap().view;
    sim.discover_partition_contexts(&client);
    let mut committed_op = 0;
    for payload in [&b"first"[..], b"second"] {
        let reply = tests::submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            STALE,
            client.send_messages(namespace, &[Bytes::from_static(payload)]),
        );
        assert_eq!(reply.header().status, 0);
        committed_op = reply.header().commit;
    }
    step_until(&mut sim, "a replica never applied both sends", |sim| {
        every_group(sim, |group| group.commit_min == committed_op)
    });
    // Only the next prepare is lost. The first two reached the device before the crash.
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }
    (sim, client, first_view, committed_op)
}

/// The primary prepares an op that no backup receives or can repair.
fn journal_the_unservable_op(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    unservable_op: u64,
) -> PrepareHeader {
    set_link_drops(sim, OLD_PRIMARY, HEADER_HOLDER, Some(is_group_prepare));
    set_link_drops(
        sim,
        HEADER_HOLDER,
        OLD_PRIMARY,
        Some(is_group_repair_request),
    );
    sim.discover_partition_contexts(client);
    sim.submit_request(
        client.client_id(),
        OLD_PRIMARY,
        client
            .send_messages(namespace, &[Bytes::from_static(b"never-acknowledged")])
            .into_generic(),
    );
    (0..SETTLE_STEPS)
        .find_map(|_| {
            let replies = sim.step();
            assert!(
                replies.is_empty(),
                "a send no backup received was answered: {:?}",
                replies[0].header()
            );
            sim.partition_journaled_header(usize::from(OLD_PRIMARY), namespace, unservable_op)
        })
        .expect("the primary must journal the send")
}

/// The stale replica returns cut off from the primary's view and answers the
/// backup's probe. The backup adopts the primary's `StartView`, which names
/// the op, and holds its header from then on, never the body.
fn adopt_the_header_only(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    lost_view: u32,
    committed_op: u64,
    unservable_op: u64,
) {
    for (from, to) in [(OLD_PRIMARY, STALE), (STALE, OLD_PRIMARY)] {
        set_link_drops(sim, from, to, Some(is_view_scoped_group_frame));
    }
    sim.replica_restart(STALE);
    step_until(sim, "the backup never adopted the primary's view", |sim| {
        group(sim, HEADER_HOLDER).is_some_and(|group| {
            group.status == Status::Normal && group.view == lost_view && group.head == unservable_op
        })
    });
    assert!(
        sim.partition_journaled_header(usize::from(HEADER_HOLDER), namespace, unservable_op)
            .is_none(),
        "the backup must hold op {unservable_op} as a header only"
    );
    assert!(
        group(sim, OLD_PRIMARY).is_some_and(|group| {
            group.status == Status::Normal && group.is_primary && group.commit_min == committed_op
        }),
        "the op must stay uncommitted on its primary: {:?}",
        groups(sim)
    );
}

/// The primary dies with the only body. It and the stale replica restart
/// on logs that stop below the op. The links carry prepares and repair
/// requests again, and no replica holds the op to answer with.
/// The primary of the next view, as `starter` picks it.
fn restart_below_the_op(
    sim: &mut Simulator,
    starter: Starter,
    committed_op: u64,
    unservable_op: u64,
) -> u8 {
    sim.replica_crash(OLD_PRIMARY);
    sim.replica_crash(STALE);
    sim.replica_restart(OLD_PRIMARY);
    sim.replica_restart(STALE);
    for (from, to) in [
        (OLD_PRIMARY, HEADER_HOLDER),
        (HEADER_HOLDER, OLD_PRIMARY),
        (OLD_PRIMARY, STALE),
        (STALE, OLD_PRIMARY),
    ] {
        set_link_drops(sim, from, to, None);
    }
    let primary = match starter {
        Starter::HeaderHolder => HEADER_HOLDER,
        Starter::Stale => {
            // The header holder is the candidate of the next view. It
            // cannot start that view without the votes of the others, and
            // the stale replica is the candidate of the view after it.
            for voter in [STALE, OLD_PRIMARY] {
                set_link_drops(sim, voter, HEADER_HOLDER, Some(is_group_do_view_change));
            }
            STALE
        }
    };
    step_until(sim, "a restarted replica never rebuilt the group", |sim| {
        every_group(sim, |_| true)
    });
    for replica in [STALE, OLD_PRIMARY] {
        assert_eq!(
            group(sim, replica).map(|group| (group.status, group.head)),
            Some((Status::Recovering, committed_op)),
            "replica {replica} must restart on a log that stops below op {unservable_op}"
        );
    }
    primary
}

/// Nobody answers the view probes of the restarted replicas, so both
/// vote on logs no view vouches for. One trusted log is short of a
/// view-change quorum, and the merge takes every replica.
/// The new primary then admits requests.
fn start_the_view_without_the_op(
    sim: &mut Simulator,
    starter: Starter,
    primary: u8,
    lost_view: u32,
    committed_op: u64,
    unservable_op: u64,
) {
    let mut voted_untrusted = [false; 3];
    let view_started = (0..SETTLE_STEPS).any(|_| {
        sim.step();
        for (voted, group) in voted_untrusted.iter_mut().zip(groups(sim)) {
            *voted |= group.is_some_and(|group| group.untrusted_log);
        }
        every_group(sim, |group| {
            group.status == Status::Normal
                && group.view > lost_view
                && group.view == group.log_view
                && !group.untrusted_log
        })
    });
    assert!(
        view_started,
        "{starter:?}: every replica reported and the group never started a view: {:?}",
        groups(sim)
    );
    assert_eq!(
        voted_untrusted,
        [true, true, false],
        "{starter:?}: only the restarted replicas {STALE} and {OLD_PRIMARY} may vote untrusted"
    );
    for (replica, group) in REPLICAS.into_iter().zip(groups(sim)) {
        assert_eq!(
            group.map(|group| (group.head, group.is_primary)),
            Some((committed_op, replica == primary)),
            "{starter:?}: replica {replica} must start the view without op \
             {unservable_op}, led by replica {primary}"
        );
    }
    for voter in [STALE, OLD_PRIMARY] {
        set_link_drops(sim, voter, HEADER_HOLDER, None);
    }
    step_until(sim, "the new primary never admitted requests", |sim| {
        admits_requests(sim, primary)
    });
}

/// Every replica journals the same log as `primary`, through
/// `unservable_op` and without the `lost` prepare, with the same offsets and
/// the payload of the new send.
fn assert_every_log_matches_the_primary(
    sim: &Simulator,
    starter: Starter,
    namespace: IggyNamespace,
    primary: u8,
    unservable_op: u64,
    lost: &PrepareHeader,
) {
    let checksums = |replica: u8| {
        sim.partition_journaled_headers(usize::from(replica), namespace, 1..=unservable_op)
            .expect("every replica hosts the group")
            .into_iter()
            .map(|(op, header)| (op, header.checksum))
            .collect::<Vec<_>>()
    };
    let expected = checksums(primary);
    assert!(
        expected.iter().map(|(op, _)| *op).eq(1..=unservable_op),
        "{starter:?}: the primary must journal every committed op, got {expected:?}"
    );
    assert_ne!(
        expected.last().map(|(_, checksum)| *checksum),
        Some(lost.checksum),
        "{starter:?}: the lost prepare must not come back"
    );
    for replica in REPLICAS {
        assert_eq!(
            checksums(replica),
            expected,
            "{starter:?}: replica {replica} journals a different log than the primary"
        );
        assert_eq!(
            sim.offsets(usize::from(replica), namespace),
            sim.offsets(usize::from(primary), namespace),
            "{starter:?}: replica {replica} holds different offsets than the primary"
        );
        assert!(
            tests::retained_prepare(sim, usize::from(replica), namespace, unservable_op)
                .body()
                .windows(PAYLOAD.len())
                .any(|bytes| bytes == PAYLOAD),
            "{starter:?}: replica {replica} lost the payload of the new send"
        );
    }
}

/// A backup can learn that an op committed before its prepare arrives, and
/// its vote names a commit only up to its head. When the replicas that held
/// the op lose it, a view starts without the op. That backup must not lead
/// the view: its commit point names an op that no replica can supply, and a
/// primary takes no request while it has committed ops left to apply.
#[test]
fn given_a_backup_that_knows_a_lost_commit_when_the_group_restarts_should_commit_a_new_send() {
    const PRIMARY: u8 = 0;
    /// Gets the commit number and never the prepare. Candidate of the view
    /// after the one that `PRIMARY` leads.
    const KNOWER: u8 = 1;
    const ACKER: u8 = 2;
    let namespace = namespace();
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    sim.set_partition_durability(namespace, iggy_common::Durability::Replicated);
    sim.seed_stream_topic_partition(namespace);
    for replica in &sim.replicas {
        materialise_partition(replica, namespace, sim.consumer_offsets_max);
    }
    step_until(&mut sim, "the fresh group never elected replica 0", |sim| {
        group(sim, PRIMARY).is_some_and(|group| group.status == Status::Normal && group.is_primary)
    });
    let first_view = group(&sim, PRIMARY).unwrap().view;

    // The empty WAL and its directory predate the unsynced send.
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }
    // The prepare reaches the acker only. The commit heartbeat reaches both.
    for holder in [PRIMARY, ACKER] {
        set_link_drops(&mut sim, holder, KNOWER, Some(is_group_prepare));
        set_link_drops(&mut sim, KNOWER, holder, Some(is_group_repair_request));
    }
    let reply = send(&mut sim, &client, PRIMARY, b"lost");
    assert_eq!(reply.header().status, 0);
    let lost_op = reply.header().commit;
    let held_before = lost_op - 1;
    step_until(&mut sim, "the backup never learned of the commit", |sim| {
        group(sim, KNOWER).is_some_and(|group| group.commit_max == lost_op)
    });
    assert_eq!(
        group(&sim, KNOWER).map(|group| group.head),
        Some(held_before),
        "the backup must know the commit of op {lost_op} without the prepare"
    );

    // Both holders lose power before their WALs sync the op.
    for holder in [PRIMARY, ACKER] {
        sim.replica_crash(holder);
    }
    for holder in [PRIMARY, ACKER] {
        sim.replica_restart(holder);
        set_link_drops(&mut sim, holder, KNOWER, None);
        set_link_drops(&mut sim, KNOWER, holder, None);
    }
    step_until(
        &mut sim,
        "a restarted replica never rebuilt the group",
        |sim| every_group(sim, |_| true),
    );
    for holder in [PRIMARY, ACKER] {
        assert_eq!(
            group(&sim, holder).map(|group| group.head),
            Some(held_before),
            "replica {holder} must restart without op {lost_op}"
        );
    }

    let leader = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step();
            REPLICAS.into_iter().find(|&replica| {
                settled_above(&sim, replica, first_view, true)
                    && admits_requests(&sim, replica)
                    && REPLICAS
                        .into_iter()
                        .any(|backup| settled_above(&sim, backup, first_view, false))
            })
        })
        .unwrap_or_else(|| panic!("no view started without op {lost_op}: {:?}", groups(&sim)));

    let reply = send(&mut sim, &client, leader, PAYLOAD);
    assert_eq!(
        reply.header().status,
        0,
        "replica {leader} leads the view and refused a send: {:?}",
        groups(&sim)
    );
    assert_eq!(
        reply.header().commit,
        lost_op,
        "the send must take the number of the op the group lost"
    );
    step_until(&mut sim, "a replica never applied the send", |sim| {
        every_group(sim, |group| {
            group.status == Status::Normal && group.commit_min == lost_op
        })
    });
    let journaled = |replica: u8| {
        sim.partition_journaled_header(usize::from(replica), namespace, lost_op)
            .map(|header| header.checksum)
    };
    assert!(journaled(leader).is_some());
    for replica in REPLICAS {
        assert_eq!(
            journaled(replica),
            journaled(leader),
            "replica {replica} journals another prepare at op {lost_op} than the primary"
        );
    }
}

/// The same loss on an idle group: no client write follows the restart. The
/// backup that knows the lost commit must still join the view the others
/// start, or the group runs one replica short until a write happens to land.
#[test]
fn given_a_backup_that_knows_a_lost_commit_when_the_group_stays_idle_should_join_the_view() {
    const PRIMARY: u8 = 0;
    const KNOWER: u8 = 1;
    const ACKER: u8 = 2;
    /// Ten times the steps that the other tests give a view to settle.
    const IDLE_STEPS: usize = 10 * SETTLE_STEPS;
    let namespace = namespace();
    let (mut sim, client) = cluster(SEED);
    sim.register_client_with_primary(&client);
    sim.set_partition_durability(namespace, iggy_common::Durability::Replicated);
    sim.seed_stream_topic_partition(namespace);
    for replica in &sim.replicas {
        materialise_partition(replica, namespace, sim.consumer_offsets_max);
    }
    step_until(&mut sim, "the fresh group never elected replica 0", |sim| {
        group(sim, PRIMARY).is_some_and(|group| group.status == Status::Normal && group.is_primary)
    });
    let first_view = group(&sim, PRIMARY).unwrap().view;

    // The empty WAL and its directory predate the unsynced send.
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }
    for holder in [PRIMARY, ACKER] {
        set_link_drops(&mut sim, holder, KNOWER, Some(is_group_prepare));
        set_link_drops(&mut sim, KNOWER, holder, Some(is_group_repair_request));
    }
    let reply = send(&mut sim, &client, PRIMARY, b"lost");
    assert_eq!(reply.header().status, 0);
    let lost_op = reply.header().commit;
    step_until(&mut sim, "the backup never learned of the commit", |sim| {
        group(sim, KNOWER).is_some_and(|group| group.commit_max == lost_op)
    });
    assert_eq!(
        group(&sim, KNOWER).map(|group| group.head),
        Some(lost_op - 1)
    );

    for holder in [PRIMARY, ACKER] {
        sim.replica_crash(holder);
    }
    for holder in [PRIMARY, ACKER] {
        sim.replica_restart(holder);
        set_link_drops(&mut sim, holder, KNOWER, None);
        set_link_drops(&mut sim, KNOWER, holder, None);
    }

    let joined = (0..IDLE_STEPS).any(|_| {
        sim.step();
        group(&sim, KNOWER)
            .is_some_and(|group| group.status == Status::Normal && group.view > first_view)
            && [PRIMARY, ACKER]
                .into_iter()
                .any(|leader| settled_above(&sim, leader, first_view, true))
    });
    assert!(
        joined,
        "backup {KNOWER} never joined the view the restarted replicas started without op \
         {lost_op}: {:?}",
        groups(&sim)
    );
}

/// Send `payload` to `replica` and step until its reply arrives. A commit can
/// wait for a resend of the prepare, which takes more steps than
/// `tests::submit_and_wait_for_reply` allows.
fn send(
    sim: &mut Simulator,
    client: &SimClient,
    replica: u8,
    payload: &'static [u8],
) -> Message<ReplyHeader> {
    sim.discover_partition_contexts(client);
    let send = client.send_messages(namespace(), &[Bytes::from_static(payload)]);
    let request = send.header().request;
    sim.submit_request(client.client_id(), replica, send.into_generic());
    (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == request)
        })
        .unwrap_or_else(|| panic!("replica {replica} never answered a send: {:?}", groups(sim)))
}

pub fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// What a failure has to show about one replica's group.
#[derive(Debug)]
struct Group {
    status: Status,
    view: u32,
    log_view: u32,
    is_primary: bool,
    head: u64,
    commit_min: u64,
    commit_max: u64,
    untrusted_log: bool,
}

/// `None` until a restarted replica has rebuilt the group.
fn group(sim: &Simulator, replica: u8) -> Option<Group> {
    let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
    let partition = shard.plane.partitions().get_by_ns(&namespace())?;
    let consensus = partition.consensus();
    Some(Group {
        status: consensus.status(),
        view: consensus.view(),
        log_view: consensus.log_view(),
        is_primary: consensus.is_primary(),
        head: consensus.sequencer().current_sequence(),
        commit_min: consensus.commit_min(),
        commit_max: consensus.commit_max(),
        untrusted_log: consensus.has_untrusted_log(),
    })
}

fn groups(sim: &Simulator) -> Vec<Option<Group>> {
    REPLICAS
        .iter()
        .map(|&replica| group(sim, replica))
        .collect()
}

fn every_group(sim: &Simulator, holds: impl Fn(&Group) -> bool) -> bool {
    groups(sim)
        .iter()
        .all(|group| group.as_ref().is_some_and(&holds))
}

/// Whether `replica` is in normal status in a view above `old_view`, as its
/// primary or as a backup.
fn settled_above(sim: &Simulator, replica: u8, old_view: u32, is_primary: bool) -> bool {
    group(sim, replica).is_some_and(|group| {
        group.status == Status::Normal && group.view > old_view && group.is_primary == is_primary
    })
}

/// Whether `replica` takes partition requests, which needs recent evidence
/// of a metadata quorum.
fn admits_requests(sim: &Simulator, replica: u8) -> bool {
    let replica = usize::from(replica);
    sim.replicas[replica].shards[0]
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(sim.outboxes[replica].monotonic_now())
}

fn step_until(sim: &mut Simulator, what: &str, reached: impl Fn(&Simulator) -> bool) {
    assert!(
        (0..SETTLE_STEPS).any(|_| {
            sim.step();
            reached(sim)
        }),
        "{what}: {:?}",
        groups(sim)
    );
}

/// Drop the packets `drops` accepts on the link from `from` to `to`.
pub fn set_link_drops(sim: &mut Simulator, from: u8, to: u8, drops: Option<fn(&Packet) -> bool>) {
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) = drops;
}

pub fn is_group_prepare(packet: &Packet) -> bool {
    prepare_for(packet, namespace().inner()).is_some()
}

pub fn is_group_repair_request(packet: &Packet) -> bool {
    is_request_prepares_for(packet, namespace().inner())
}

pub fn is_group_do_view_change(packet: &Packet) -> bool {
    packet.message.header().command == Command::DoViewChange
        && view_scoped_partition_frame(&packet.message)
            .is_some_and(|(group, _, _)| group == namespace())
}

/// A frame of this group that only a member of its view acts on.
fn is_view_scoped_group_frame(packet: &Packet) -> bool {
    view_scoped_partition_frame(&packet.message).is_some_and(|(group, _, _)| group == namespace())
}
