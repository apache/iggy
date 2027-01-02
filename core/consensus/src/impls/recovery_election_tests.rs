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

//! The probe-exhaustion election of a restarted replica.
//!
//! A replica that restarts probes for the current view and, when nobody
//! answers, elects on its recovered log as though the whole cluster had
//! restarted. Under `replicated` durability that log can be shorter than what
//! the replica acked before the crash, so the fallback is safe only when the
//! quorum it elects with still holds every committed op.

#![expect(
    unused_results,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::*;
use crate::dvc_merge::suffix_all_present;
use crate::test_bus::{NoopBus, advance_and_tick};
use crate::view_change_quorum::encode_prepare_headers;
use crate::{HistoryRecovery, LocalPipeline, RecoveryReply};
use iggy_binary_protocol::{
    CommitEntry, CommitReplyEntry, DoViewChangeHeader, HEADER_SIZE, Operation,
    RequestStartViewHeader, StartViewChangeHeader, StartViewHeader,
};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};
use server_common::tracing_capture::{LoggedEvent, logged_events};
use tracing::Level;

const REPLICA_COUNT: u8 = 3;
/// Primary of `OLD_VIEW`, crashed holding only part of what it committed.
const RESTARTED_PRIMARY: u8 = 0;
/// Crashed earlier, behind the committed tail.
const LAGGING_BACKUP: u8 = 1;
/// The only replica that never crashed, and the only one holding the tail.
const SURVIVOR: u8 = 2;
const OLD_VIEW: u32 = 3;
/// `RESTARTED_PRIMARY` committed through here with `SURVIVOR`'s acks.
const COMMITTED: u64 = 10;
/// What `RESTARTED_PRIMARY`'s WAL held at the crash: its own appends of
/// `RECOVERED_HEAD + 1..=COMMITTED` were queued but not yet written, which
/// `replicated` durability acknowledges.
const RECOVERED_HEAD: u64 = 7;
/// `LAGGING_BACKUP` crashed before the tail was prepared.
const LAGGING_HEAD: u64 = 5;
/// Enough for several probe exhaustions and status escalations.
const TICKS: u64 = 4 * TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS * PROBE_ATTEMPTS_MAX as u64;

fn group() -> u64 {
    IggyNamespace::new(0, 0, 0).inner()
}

/// Op `op` of the log every replica shares up to its own head, hash-chained
/// from op 1 so the merge accepts it.
fn prepare(op: u64) -> PrepareHeader {
    let mut parent = 0;
    let mut header = PrepareHeader::default();
    for at in 1..=op {
        header = PrepareHeader {
            cluster: 1,
            command: Command::Prepare,
            operation: Operation::SendMessages,
            op: at,
            view: OLD_VIEW,
            parent,
            commit: at - 1,
            timestamp: at,
            ..Default::default()
        };
        header.checksum = header.identity_checksum();
        parent = header.checksum;
    }
    header
}

/// A replica rebooted from a WAL ending at `head`, joining as the boot path
/// does when the WAL recovered a frontier: probing, with the fallback
/// election allowed. `log_complete` is false under `replicated` durability,
/// which acknowledges a prepare before its write reaches the disk.
fn restarted(replica: u8, head: u64, log_complete: bool) -> VsrConsensus<NoopBus, LocalPipeline> {
    let commit = prepare(head).commit;
    let mut consensus = VsrConsensus::new(
        1,
        replica,
        REPLICA_COUNT,
        group(),
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    consensus.sequencer().set_sequence(head);
    consensus.restore_commit_state(commit, commit);
    consensus.set_last_prepare_checksum(prepare(head).checksum);
    consensus.set_local_dvc_suffix(suffix_all_present(
        (commit..=head).rev().map(prepare).collect(),
    ));
    consensus.set_recovery_election_allowed(true);
    consensus.set_recovered_log_complete(log_complete);
    consensus.join(JoinMode::ProbeAsBackup {
        await_state_transfer: false,
    });
    consensus
}

/// A backup of `OLD_VIEW` holding the whole committed log, in normal
/// operation.
fn backup_in_old_view(replica: u8) -> VsrConsensus<NoopBus, LocalPipeline> {
    let mut consensus = VsrConsensus::new(
        1,
        replica,
        REPLICA_COUNT,
        group(),
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_view(OLD_VIEW);
    consensus.set_log_view(OLD_VIEW);
    consensus.sequencer().set_sequence(COMMITTED);
    consensus.restore_commit_state(COMMITTED - 1, COMMITTED - 1);
    consensus.set_local_dvc_suffix(suffix_all_present(
        (COMMITTED - 1..=COMMITTED).rev().map(prepare).collect(),
    ));
    consensus.init();
    consensus
}

/// A backup of `OLD_VIEW` holding the whole committed log, voting to replace
/// its crashed primary while nobody else is up to join the vote.
fn survivor_voting_alone(plane: PlaneKind) -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = backup_in_old_view(SURVIVOR);
    while !consensus.votes_to_leave_view() {
        advance_and_tick(&consensus, plane);
    }
    assert_eq!(
        (consensus.status(), consensus.view()),
        (Status::Normal, OLD_VIEW)
    );
    consensus
}

fn message<H: ConsensusHeader>(body: usize, fill: impl FnOnce(&mut H)) -> Message<H> {
    Message::<H>::new(HEADER_SIZE + body).transmute_header(|_, header: &mut H| fill(header))
}

/// Messages one `Cluster::deliver` may carry before it counts as a loop:
/// orders of magnitude above what one tick of three replicas provokes.
const DELIVERIES_PER_ROUND_MAX: usize = 10_000;

struct DeliveredDoViewChange {
    from: u8,
    to: u8,
    view: u32,
    untrusted_log: bool,
}

struct Cluster {
    replicas: Vec<VsrConsensus<NoopBus, LocalPipeline>>,
    plane: PlaneKind,
    /// Every `DoViewChange` delivered.
    do_view_changes: Vec<DeliveredDoViewChange>,
    /// Deliver each `DoViewChange` to every peer rather than to its target,
    /// as the shard dispatches it.
    broadcast_do_view_changes: bool,
    /// Messages delivered so far.
    delivered: usize,
}

impl Cluster {
    fn replica(&self, index: u8) -> &VsrConsensus<NoopBus, LocalPipeline> {
        &self.replicas[usize::from(index)]
    }

    /// Deliver `outbox` and every reply it provokes, dropping whatever
    /// `reachable` rules out, until nothing is left in flight.
    fn deliver(
        &mut self,
        mut outbox: VecDeque<(u8, VsrAction)>,
        reachable: impl Fn(u8, u8) -> bool,
    ) {
        let mut round = 0;
        while let Some((from, action)) = outbox.pop_front() {
            for to in 0..REPLICA_COUNT {
                if to == from || !reachable(from, to) {
                    continue;
                }
                round += 1;
                self.refresh_suffix(to);
                assert!(
                    round <= DELIVERIES_PER_ROUND_MAX,
                    "unbounded message loop: {round} messages provoked in one round, \
                     the last {action:?} from replica {from} to {to}"
                );
                self.delivered += 1;
                for reply in self.receive(from, to, &action) {
                    outbox.push_back((to, reply));
                }
            }
            // The shard starts a parked view once repair covers the merged
            // log. Every op in it is offered by a quorum member here, so the
            // repair is assumed to succeed.
            for index in 0..REPLICA_COUNT {
                for action in self.replica(index).start_pending_view(self.plane) {
                    outbox.push_back((index, action));
                }
            }
        }
    }

    /// Snapshot the suffix again once the last snapshot stopped matching, as
    /// the shard does before every handler. With no journal here, a replica
    /// holds the shared history up to its head.
    fn refresh_suffix(&self, index: u8) {
        let replica = self.replica(index);
        if replica.local_dvc_suffix_stale() {
            let head = replica.sequencer().current_sequence();
            let commit = replica.commit_max().min(head);
            replica.set_local_dvc_suffix(suffix_all_present(
                (commit.max(1)..=head).rev().map(prepare).collect(),
            ));
        }
    }

    fn receive(&mut self, from: u8, to: u8, action: &VsrAction) -> Vec<VsrAction> {
        let plane = self.plane;
        let receiver = self.replica(to);
        match action {
            VsrAction::SendStartViewChange { view, group } => {
                let svc = message(0, |header: &mut StartViewChangeHeader| {
                    header.command = Command::StartViewChange;
                    header.cluster = 1;
                    header.size = u32::try_from(HEADER_SIZE).unwrap();
                    header.replica = from;
                    header.view = *view;
                    header.group = *group;
                });
                receiver.handle_start_view_change(plane, svc.header())
            }
            VsrAction::SendDoViewChange { target, .. }
                if self.broadcast_do_view_changes || *target == to =>
            {
                self.receive_do_view_change(from, to, action)
            }
            VsrAction::SendRequestStartView { view, group } => {
                // The shard stamps each probe with the prober's incarnation.
                let incarnation = self.replica(from).incarnation();
                let probe = message(0, |header: &mut RequestStartViewHeader| {
                    header.command = Command::RequestStartView;
                    header.cluster = 1;
                    header.size = u32::try_from(HEADER_SIZE).unwrap();
                    header.replica = from;
                    header.view = *view;
                    header.group = *group;
                    header.incarnation = incarnation;
                });
                receiver.handle_request_start_view(plane, probe.header())
            }
            VsrAction::SendStartView { target, .. } if target.is_none_or(|target| target == to) => {
                self.receive_start_view(from, to, action)
            }
            // Heartbeats keep a settled view settled; nothing else in this
            // harness carries them.
            VsrAction::SendCommit {
                view,
                commit,
                group,
                timestamp_monotonic,
                heartbeat_state,
                target,
            } if target.is_none_or(|target| target == to) => {
                let heartbeat = CommitEntry::new(
                    *group,
                    0,
                    *view,
                    *commit,
                    *timestamp_monotonic,
                    *heartbeat_state,
                    from,
                    0,
                );
                receiver
                    .handle_commit(&heartbeat)
                    .reply(&heartbeat)
                    .into_iter()
                    .collect()
            }
            VsrAction::SendCommitReply {
                view,
                group,
                timestamp_monotonic,
                target,
                ..
            } if *target == to => {
                let reply = CommitReplyEntry::new(*group, 0, *view, *timestamp_monotonic, from, 0);
                receiver.handle_commit_reply(&reply);
                Vec::new()
            }
            VsrAction::SendDoViewChange { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendPrepareOk { .. }
            | VsrAction::RetransmitPrepares { .. }
            | VsrAction::RetryLocalWrite { .. }
            | VsrAction::RebuildPipeline { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommit { .. }
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. } => Vec::new(),
        }
    }

    /// Hands `to` the `DoViewChange` that `from` sends for `action`, and
    /// records it.
    fn receive_do_view_change(&mut self, from: u8, to: u8, action: &VsrAction) -> Vec<VsrAction> {
        let VsrAction::SendDoViewChange {
            view,
            log_view,
            op,
            commit,
            group,
            suffix,
            untrusted_log,
            log_scanned,
            ..
        } = action
        else {
            unreachable!("`receive` routes only a `SendDoViewChange` here");
        };
        let plane = self.plane;
        let mut dvc = message(suffix.encoded_len(), |header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.size = u32::try_from(HEADER_SIZE + suffix.encoded_len()).unwrap();
            header.replica = from;
            header.view = *view;
            header.log_view = *log_view;
            header.op = *op;
            header.commit = *commit;
            header.group = *group;
            if *untrusted_log {
                header.flags |= DoViewChangeHeader::FLAG_UNTRUSTED_LOG;
            }
            if *log_scanned {
                header.flags |= DoViewChangeHeader::FLAG_LOG_SCANNED;
            }
            header.nack_bitset = suffix.nack_bitset();
            header.present_bitset = suffix.present_bitset();
        });
        suffix.encode_into(&mut dvc.as_mut_slice()[HEADER_SIZE..]);
        self.do_view_changes.push(DeliveredDoViewChange {
            from,
            to,
            view: *view,
            untrusted_log: *untrusted_log,
        });
        self.replica(to)
            .handle_do_view_change(plane, dvc.header(), &dvc.as_slice()[HEADER_SIZE..])
    }

    /// Hands `to` the `StartView` that `from` sends for `action`.
    fn receive_start_view(&self, from: u8, to: u8, action: &VsrAction) -> Vec<VsrAction> {
        let VsrAction::SendStartView {
            view,
            op,
            commit,
            incarnation,
            group,
            suffix,
            ..
        } = action
        else {
            unreachable!("`receive` routes only a `SendStartView` here");
        };
        let plane = self.plane;
        let receiver = self.replica(to);
        let body = suffix.len() * size_of::<PrepareHeader>();
        let mut start_view = message(body, |header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = 1;
            header.size = u32::try_from(HEADER_SIZE + body).unwrap();
            header.replica = from;
            header.view = *view;
            header.op = *op;
            header.commit = *commit;
            header.incarnation = *incarnation;
            header.group = *group;
        });
        encode_prepare_headers(suffix, &mut start_view.as_mut_slice()[HEADER_SIZE..]);
        let actions = receiver.handle_start_view(
            plane,
            start_view.header(),
            &start_view.as_slice()[HEADER_SIZE..],
        );
        // No journal here to repair from: the adopted log stands in
        // for the bodies a real backup would fetch before it
        // settles its proof and trusts its log again.
        receiver.untrusted_log.set(false);
        actions
    }

    /// The invariant: a replica settled in a view newer than `OLD_VIEW` holds
    /// a log covering every op committed in `OLD_VIEW`.
    fn assert_committed_ops_survive(&self, tick: u64) {
        for replica in &self.replicas {
            if replica.status() != Status::Normal || replica.log_view() <= OLD_VIEW {
                continue;
            }
            let head = replica.sequencer().current_sequence();
            let voters: Vec<u8> = self
                .do_view_changes
                .iter()
                .filter(|delivered| delivered.view == replica.log_view())
                .map(|delivered| delivered.from)
                .chain(std::iter::once(replica.primary_index(replica.log_view())))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            assert!(
                head >= COMMITTED,
                "tick {tick}: replica {} is Normal in view {} with head {head}, dropping \
                 ops {}..={COMMITTED} committed in view {OLD_VIEW}. The view was formed from \
                 the DoViewChanges of replicas {voters:?}; only replica {SURVIVOR} (status \
                 {:?}, view {}) holds those ops",
                replica.replica(),
                replica.log_view(),
                head + 1,
                self.replica(SURVIVOR).status(),
                self.replica(SURVIVOR).view(),
            );
        }
    }
}

impl Cluster {
    /// Tick every replica `ticks` times, delivering what `reachable` allows
    /// and checking the committed-ops invariant after every tick.
    fn run(&mut self, ticks: u64, reachable: impl Fn(u8, u8) -> bool) {
        for tick in 0..ticks {
            let mut outbox = VecDeque::new();
            for index in 0..REPLICA_COUNT {
                self.refresh_suffix(index);
                for action in advance_and_tick(self.replica(index), self.plane) {
                    outbox.push_back((index, action));
                }
            }
            self.deliver(outbox, &reachable);
            self.assert_committed_ops_survive(tick);
        }
    }

    /// Every replica settled in one view newer than `OLD_VIEW`, holding at
    /// least `head`, and trusting its log again.
    fn assert_settled(&self, head: u64) {
        let view = self.replica(0).view();
        for replica in &self.replicas {
            assert_eq!(
                replica.status(),
                Status::Normal,
                "replica {} never settled",
                replica.replica()
            );
            assert_eq!(replica.view(), view, "replicas settled in different views");
            assert!(view > OLD_VIEW);
            assert!(replica.sequencer().current_sequence() >= head);
            assert!(!replica.has_untrusted_log());
        }
    }
}

/// Two replicas restart after a double crash, the primary having lost the
/// tail of what it committed. The survivor holding that tail is a backup, so
/// it answers no probe. Its votes reach the restarted pair while they probe
/// (and are ignored), and its traffic is then delayed past their fallback
/// election, which an asynchronous network permits. Whatever the restarted
/// pair decide without it must still contain the committed ops.
#[test]
fn given_survivor_voting_alone_when_restarted_pair_elects_should_keep_committed_ops() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    assert_eq!(
        cluster.replica(RESTARTED_PRIMARY).status(),
        Status::Recovering
    );
    assert_eq!(cluster.replica(LAGGING_BACKUP).status(), Status::Recovering);

    for tick in 0..TICKS {
        let mut outbox = VecDeque::new();
        for index in 0..REPLICA_COUNT {
            for action in advance_and_tick(cluster.replica(index), plane) {
                outbox.push_back((index, action));
            }
        }
        let probing = [RESTARTED_PRIMARY, LAGGING_BACKUP]
            .iter()
            .all(|index| cluster.replica(*index).status() == Status::Recovering);
        cluster.deliver(outbox, |from, _| probing || from != SURVIVOR);
        cluster.assert_committed_ops_survive(tick);
    }
}

/// The double crash again, with the survivor's traffic never lost. The
/// restarted pair may not settle a view without it, and once it reports
/// the cluster settles holding every committed op.
#[test]
fn given_survivor_voting_alone_when_it_stays_reachable_should_settle_with_committed_ops() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// A primary that restarts with its whole log probes for its own view. Each
/// backup that gets the probe votes at once, so the group elects before a
/// heartbeat timeout. The backups never tick here, so neither can time out.
#[test]
fn given_a_restarted_primary_when_both_backups_get_its_probe_should_elect_without_a_heartbeat_timeout()
 {
    const NEXT_PRIMARY: u8 = 1;
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, true),
            backup_in_old_view(NEXT_PRIMARY),
            backup_in_old_view(SURVIVOR),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    let probe = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .find_map(|_| {
            advance_and_tick(cluster.replica(RESTARTED_PRIMARY), plane)
                .into_iter()
                .find(|action| matches!(action, VsrAction::SendRequestStartView { .. }))
        })
        .expect("a restarted replica must probe before a heartbeat timeout");
    cluster.deliver(VecDeque::from([(RESTARTED_PRIMARY, probe)]), |_, _| true);

    cluster.assert_settled(COMMITTED);
    assert!(cluster.replica(NEXT_PRIMARY).is_primary());
}

#[test]
fn given_a_one_way_partition_when_heartbeat_replies_cannot_return_should_elect_a_reachable_primary()
{
    for plane in [PlaneKind::Metadata, PlaneKind::Partitions] {
        let mut cluster = Cluster {
            replicas: (0..REPLICA_COUNT).map(backup_in_old_view).collect(),
            plane,
            do_view_changes: Vec::new(),
            broadcast_do_view_changes: true,
            delivered: 0,
        };
        cluster.run(TICKS, |_, to| to != RESTARTED_PRIMARY);
        assert!(!cluster.replica(RESTARTED_PRIMARY).is_acting_primary());
        for replica in [LAGGING_BACKUP, SURVIVOR] {
            assert_eq!(cluster.replica(replica).status(), Status::Normal);
            assert_eq!(cluster.replica(replica).view(), OLD_VIEW + 1);
        }
        assert!(cluster.replica(LAGGING_BACKUP).is_primary());
        cluster.run(TICKS, |_, _| true);
        cluster.assert_settled(COMMITTED);
    }
}

/// The survivor is cut off for good. The restarted pair, a quorum by
/// count, must stay unavailable rather than settle on their short logs, and
/// recover as soon as the survivor is back.
#[test]
fn given_survivor_partitioned_when_restarted_pair_elects_should_halt_until_it_returns() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |from, to| from != SURVIVOR && to != SURVIVOR);

    for index in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        let replica = cluster.replica(index);
        assert_eq!(replica.status(), Status::ViewChange);
        assert!(
            replica.has_untrusted_log(),
            "the fallback election left replica {index} trusting a log that may lack \
             acknowledged ops"
        );
    }

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// Every replica restarted together and nobody is left to answer a probe.
/// The fallback election must still settle, on the longest log: under
/// `replicated` durability an op the shorter logs lack may have been
/// acknowledged by them before their crash.
#[test]
fn given_full_cluster_restart_when_every_replica_reports_should_settle_on_the_longest_log() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            restarted(SURVIVOR, RECOVERED_HEAD, false),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// A full restart where one replica's partition boots without the fallback
/// election, awaiting a state transfer. Every log is untrusted, so a view
/// needs every replica, and the barred replica supplies its share as an
/// empty vote: the view starts on the logs that elected, and the barred
/// replica joins it through the `StartView`.
#[test]
fn given_full_restart_with_one_replica_barred_from_election_when_logs_are_untrusted_should_settle_on_its_empty_vote_without_dropping_ops()
 {
    let plane = PlaneKind::Partitions;
    let barred = restarted(SURVIVOR, COMMITTED, false);
    barred.set_recovery_election_allowed(false);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            barred,
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
    let empty_votes = cluster
        .do_view_changes
        .iter()
        .filter(|delivered| delivered.from == SURVIVOR)
        .count();
    assert!(empty_votes > 0, "the barred replica never voted");
    assert!(
        cluster
            .do_view_changes
            .iter()
            .filter(|delivered| delivered.from == SURVIVOR)
            .all(|delivered| delivered.untrusted_log),
        "an empty vote must never read as a trusted log"
    );
}

#[test]
fn given_a_barred_replica_vote_when_built_should_not_mark_it_scanned() {
    let barred = restarted(SURVIVOR, COMMITTED, false);
    barred.set_recovery_election_allowed(false);
    let placeholder = barred
        .empty_do_view_change(PlaneKind::Partitions, OLD_VIEW + 1)
        .expect("a barred replica answers a view change with its empty vote");
    assert!(placeholder.is_empty_vote());
    let VsrAction::SendDoViewChange { log_scanned, .. } = placeholder else {
        panic!("empty_do_view_change builds a DoViewChange");
    };
    assert!(!log_scanned, "an empty vote vouches for no journal");
}

/// A replica that verifies its storage after a restart votes untrusted, and
/// a journal with nothing in it gives the numbers of an empty vote. The
/// vote still comes from that journal, so it is no placeholder.
#[test]
fn given_a_recovering_replica_with_an_empty_journal_when_it_votes_should_not_send_a_placeholder() {
    let consensus = VsrConsensus::new(
        1,
        RESTARTED_PRIMARY,
        REPLICA_COUNT,
        group(),
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.begin_storage_recovery();

    let vote = consensus.build_do_view_change(LAGGING_BACKUP);
    let VsrAction::SendDoViewChange {
        log_view,
        op,
        commit,
        ref suffix,
        untrusted_log,
        log_scanned,
        ..
    } = vote
    else {
        panic!("build_do_view_change builds a DoViewChange");
    };
    assert_eq!((log_view, op, commit), (0, 0, 0));
    assert!(suffix.is_empty());
    assert!(untrusted_log && log_scanned);
    assert!(!vote.is_empty_vote());
}

/// The barred replica is the candidate of the first view the others elect.
/// It may vote but never lead: it stays `Recovering` until a `StartView`
/// from another primary, so the others move past its view and settle.
#[test]
fn given_barred_replica_is_the_next_primary_candidate_when_others_elect_should_never_lead() {
    let plane = PlaneKind::Partitions;
    let barred = restarted(LAGGING_BACKUP, COMMITTED, false);
    barred.set_recovery_election_allowed(false);
    assert_eq!(barred.primary_index(OLD_VIEW + 1), LAGGING_BACKUP);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            barred,
            restarted(SURVIVOR, RECOVERED_HEAD, false),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    for tick in 0..TICKS {
        let mut outbox = VecDeque::new();
        for index in 0..REPLICA_COUNT {
            for action in advance_and_tick(cluster.replica(index), plane) {
                outbox.push_back((index, action));
            }
        }
        cluster.deliver(outbox, |_, _| true);
        cluster.assert_committed_ops_survive(tick);
        let barred = cluster.replica(LAGGING_BACKUP);
        assert!(
            barred.status() == Status::Recovering
                || (barred.status() == Status::Normal && !barred.is_primary()),
            "tick {tick}: the barred replica left Recovering on its own: status {:?}, view {}",
            barred.status(),
            barred.view()
        );
    }

    cluster.assert_settled(COMMITTED);
    assert!(!cluster.replica(LAGGING_BACKUP).is_primary());
}

/// Cut off from everyone but the barred replica's own SVC and DVC traffic,
/// an empty voter stays `Recovering` and in its own view: voting is not
/// joining.
#[test]
fn given_barred_replica_when_it_only_hears_a_view_change_should_stay_recovering() {
    let plane = PlaneKind::Partitions;
    let barred = restarted(SURVIVOR, COMMITTED, false);
    barred.set_recovery_election_allowed(false);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            restarted(LAGGING_BACKUP, COMMITTED, false),
            barred,
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    let view = cluster.replica(SURVIVOR).view();

    // The barred replica hears everything, its votes reach nobody.
    cluster.run(TICKS, |from, _| from != SURVIVOR);

    let barred = cluster.replica(SURVIVOR);
    assert_eq!(barred.status(), Status::Recovering);
    assert_eq!(barred.view(), view);
    assert!(
        cluster
            .do_view_changes
            .iter()
            .all(|delivered| delivered.from != SURVIVOR)
    );
    for index in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        assert_eq!(cluster.replica(index).status(), Status::ViewChange);
        assert!(cluster.replica(index).has_untrusted_log());
    }
}

/// A barred copy whose durable view is one above a healthy group refuses
/// every `StartView` below that view, so the group comes up to it.
#[test]
fn given_a_barred_replica_whose_durable_view_is_ahead_when_the_group_stays_healthy_should_rejoin() {
    let mut barred = VsrConsensus::new(
        1,
        SURVIVOR,
        REPLICA_COUNT,
        group(),
        NoopBus,
        LocalPipeline::new(),
    );
    barred.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW + 1, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    barred.sequencer().set_sequence(COMMITTED);
    barred.restore_commit_state(COMMITTED - 1, COMMITTED - 1);
    barred.set_last_prepare_checksum(prepare(COMMITTED).checksum);
    barred.set_incarnation(0x2222);
    barred.set_recovery_election_allowed(false);
    barred.set_recovered_log_complete(false);
    barred.join(JoinMode::ProbeAsBackup {
        await_state_transfer: true,
    });
    barred.require_recovery_view();
    for member in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        barred.record_recovery_view(RecoveryReply {
            member,
            view: OLD_VIEW,
            trusted: true,
            history: CopyHistory::Recorded,
            unserved: false,
            retired: 0,
        });
    }
    assert_eq!(barred.view(), OLD_VIEW + 1);
    let mut cluster = Cluster {
        replicas: vec![
            backup_in_old_view(RESTARTED_PRIMARY),
            backup_in_old_view(LAGGING_BACKUP),
            barred,
        ],
        plane: PlaneKind::Partitions,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    assert!(cluster.replica(RESTARTED_PRIMARY).is_acting_primary());

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// A restarted replica still probing may yet elect on its log, which can
/// hold ops nobody else has. It must not cast an empty vote that would let
/// the others start a view without that log.
#[test]
fn given_full_restart_when_a_replica_still_probes_should_wait_for_its_log() {
    let plane = PlaneKind::Partitions;
    let slow = restarted(SURVIVOR, COMMITTED, false);
    slow.set_probe_attempts_max(4 * PROBE_ATTEMPTS_MAX);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, false),
            slow,
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(2 * TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// Persisted recovery never needs the barred replica, so it stays silent
/// and the trusted pair settle as a plain quorum.
#[test]
fn given_complete_logs_when_a_replica_is_barred_should_send_no_empty_vote() {
    let plane = PlaneKind::Partitions;
    let barred = restarted(SURVIVOR, COMMITTED, true);
    barred.set_recovery_election_allowed(false);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, true),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, true),
            barred,
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
    assert!(
        cluster
            .do_view_changes
            .iter()
            .all(|delivered| delivered.from != SURVIVOR && !delivered.untrusted_log)
    );
}

/// `persisted` acknowledges only what reached the disk, so a restarted log
/// holds every op it acknowledged and the restarted pair keep the fast
/// fallback: they settle without waiting for the survivor.
#[test]
fn given_complete_recovered_logs_when_survivor_is_silent_should_elect_without_it() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, true),
            restarted(LAGGING_BACKUP, LAGGING_HEAD, true),
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |from, to| from != SURVIVOR && to != SURVIVOR);

    let settled: Vec<u8> = [RESTARTED_PRIMARY, LAGGING_BACKUP]
        .into_iter()
        .filter(|index| {
            let replica = cluster.replica(*index);
            replica.status() == Status::Normal && replica.log_view() > OLD_VIEW
        })
        .collect();
    assert_eq!(settled, vec![RESTARTED_PRIMARY, LAGGING_BACKUP]);
    assert!(
        cluster
            .replicas
            .iter()
            .all(|replica| !replica.has_untrusted_log())
    );
}

/// An untrusted primary candidate holding a quorum of `DoViewChange`s waits
/// for the last one, and the merge keeps the op only that sender holds even
/// though both restarted senders lack it.
#[test]
fn given_untrusted_primary_candidate_when_a_quorum_reports_should_wait_for_every_replica() {
    let plane = PlaneKind::Partitions;
    let candidate = restarted(LAGGING_BACKUP, LAGGING_HEAD, false);
    while candidate.status() == Status::Recovering {
        advance_and_tick(&candidate, plane);
    }
    let view = candidate.view();
    assert_eq!(candidate.primary_index(view), LAGGING_BACKUP);
    assert!(candidate.has_untrusted_log());
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            candidate,
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    let do_view_change =
        |head: u64, commit: u64, untrusted_log: bool| VsrAction::SendDoViewChange {
            view,
            target: LAGGING_BACKUP,
            log_view: OLD_VIEW,
            op: head,
            commit,
            group: group(),
            suffix: suffix_all_present((commit..=head).rev().map(prepare).collect()),
            untrusted_log,
            log_scanned: true,
        };

    cluster.receive(
        RESTARTED_PRIMARY,
        LAGGING_BACKUP,
        &do_view_change(RECOVERED_HEAD, RECOVERED_HEAD - 1, true),
    );
    assert!(
        !cluster.replica(LAGGING_BACKUP).view_log_is_pending(),
        "decided a view from {} of {REPLICA_COUNT} DoViewChanges",
        cluster.replica(LAGGING_BACKUP).quorum_view_change()
    );

    cluster.receive(
        SURVIVOR,
        LAGGING_BACKUP,
        &do_view_change(COMMITTED, COMMITTED - 1, false),
    );
    let candidate = cluster.replica(LAGGING_BACKUP);
    assert_eq!(
        candidate.with_pending_view_log(|log| log.op_head),
        Some(COMMITTED),
        "the merge dropped ops only the survivor holds"
    );
    candidate.start_pending_view(plane);
    assert_eq!(candidate.status(), Status::Normal);
    assert!(!candidate.has_untrusted_log());
}

/// A restarted candidate that elected alone on its untrusted log, halted
/// in the view change it leads.
fn halted_candidate(plane: PlaneKind) -> VsrConsensus<NoopBus, LocalPipeline> {
    let candidate = restarted(LAGGING_BACKUP, LAGGING_HEAD, false);
    while candidate.status() == Status::Recovering {
        advance_and_tick(&candidate, plane);
    }
    assert_eq!(candidate.status(), Status::ViewChange);
    assert!(candidate.has_untrusted_log());
    candidate
}

/// The journal can prove the view log during a view change. The untrusted
/// mark still stands, as only a view the replica is normal in clears it.
#[test]
fn given_an_untrusted_candidate_when_its_view_log_proof_settles_in_the_view_change_should_stay_untrusted()
 {
    let candidate = halted_candidate(PlaneKind::Partitions);
    candidate.settle_view_log_proof();
    assert_eq!(candidate.status(), Status::ViewChange);
    assert!(
        candidate.has_untrusted_log(),
        "the proof cleared the mark of a log that may lack acknowledged ops"
    );
}

/// The halt looks like an ordinary stuck view change, so the warning names
/// the view, its primary and the voters whose `DoViewChange` it waits for.
#[test]
fn given_an_untrusted_candidate_when_its_view_change_halts_should_warn_naming_the_voters_it_awaits()
{
    const HALTED_VIEW: u32 = OLD_VIEW + 1;
    let plane = PlaneKind::Partitions;
    let candidate = halted_candidate(plane);
    assert_eq!(candidate.view(), HALTED_VIEW);

    let events = logged_events(|| {
        let _ = candidate.handle_view_change_status_timeout(plane);
    });

    assert_eq!(
        events
            .into_iter()
            .filter(|event| event.level == Level::WARN)
            .collect::<Vec<_>>(),
        [LoggedEvent {
            target: "consensus::impls",
            level: Level::WARN,
            fields: vec![
                ("awaited_do_view_change", "[0, 2]".to_owned()),
                (
                    "message",
                    "view change halted: this replica elected on a log that may lack \
                     acknowledged ops, so no view starts until a quorum of replicas with \
                     intact logs, or every replica, reports"
                        .to_owned()
                ),
                ("namespace_raw", group().to_string()),
                ("primary", LAGGING_BACKUP.to_string()),
                ("replica", LAGGING_BACKUP.to_string()),
                ("view", HALTED_VIEW.to_string()),
                ("view_change_timeouts", "1".to_owned()),
            ],
        }]
    );
}

/// A halt can last hours, so the warning repeats on the 1st, 2nd, 4th ...
/// 64th status timeout and then on every 64th, with the count so far.
#[test]
fn given_a_halted_untrusted_view_change_when_status_timeouts_repeat_should_warn_on_powers_of_two_then_every_64th()
 {
    const TIMEOUTS: u32 = 193;
    const WARNED: [u32; 9] = [1, 2, 4, 8, 16, 32, 64, 128, 192];
    let plane = PlaneKind::Partitions;
    let candidate = halted_candidate(plane);

    let warned: Vec<(u32, Option<String>)> = (1..=TIMEOUTS)
        .flat_map(|timeout| {
            logged_events(|| {
                let _ = candidate.handle_view_change_status_timeout(plane);
            })
            .into_iter()
            .filter(|event| event.level == Level::WARN)
            .map(move |event| {
                let count = event
                    .fields
                    .into_iter()
                    .find(|(name, _)| *name == "view_change_timeouts")
                    .map(|(_, count)| count);
                (timeout, count)
            })
        })
        .collect();

    assert_eq!(
        warned,
        WARNED.map(|timeout| (timeout, Some(timeout.to_string())))
    );
}

/// The lagging backup never restarted, so it trusts its log and is the
/// candidate of the next view. The restarted primary's `DoViewChange`
/// completes a quorum by count while the survivor holding the committed tail
/// is cut off. Flagged untrusted, it does not complete a trusted one, so the
/// candidate waits for the survivor rather than dropping the tail.
#[test]
fn given_trusted_lagging_primary_when_restarted_replica_completes_its_quorum_should_keep_committed_ops()
 {
    let plane = PlaneKind::Partitions;
    let lagging = {
        let mut consensus = VsrConsensus::new(
            1,
            LAGGING_BACKUP,
            REPLICA_COUNT,
            group(),
            NoopBus,
            LocalPipeline::new(),
        );
        consensus.set_view(OLD_VIEW);
        consensus.set_log_view(OLD_VIEW);
        consensus.sequencer().set_sequence(LAGGING_HEAD);
        consensus.restore_commit_state(LAGGING_HEAD - 1, LAGGING_HEAD - 1);
        consensus.set_local_dvc_suffix(suffix_all_present(
            (LAGGING_HEAD - 1..=LAGGING_HEAD)
                .rev()
                .map(prepare)
                .collect(),
        ));
        consensus.set_recovered_log_complete(false);
        consensus.init();
        consensus
    };
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            lagging,
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |from, to| from != SURVIVOR && to != SURVIVOR);

    assert!(!cluster.replica(LAGGING_BACKUP).has_untrusted_log());
    assert!(cluster.replica(RESTARTED_PRIMARY).has_untrusted_log());
    for delivered in &cluster.do_view_changes {
        assert_eq!(
            delivered.untrusted_log,
            delivered.from == RESTARTED_PRIMARY,
            "replica {} sent a DoViewChange misreporting its log",
            delivered.from
        );
    }
    assert!(
        cluster
            .do_view_changes
            .iter()
            .any(|delivered| delivered.from == RESTARTED_PRIMARY)
    );

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// A trusted candidate counts its own `DoViewChange` as trusted: with one
/// trusted peer it has a quorum and merges without the untrusted one, even
/// though that sender reports the longest log.
#[test]
fn given_trusted_candidate_when_one_trusted_peer_reports_should_merge_without_the_untrusted_log() {
    let plane = PlaneKind::Partitions;
    let candidate = {
        let mut consensus = VsrConsensus::new(
            1,
            LAGGING_BACKUP,
            REPLICA_COUNT,
            group(),
            NoopBus,
            LocalPipeline::new(),
        );
        consensus.set_view(OLD_VIEW);
        consensus.set_log_view(OLD_VIEW);
        consensus.sequencer().set_sequence(RECOVERED_HEAD);
        consensus.restore_commit_state(LAGGING_HEAD, LAGGING_HEAD);
        consensus.set_local_dvc_suffix(suffix_all_present(
            (LAGGING_HEAD..=RECOVERED_HEAD).rev().map(prepare).collect(),
        ));
        consensus.set_recovered_log_complete(false);
        consensus.init();
        // Its primary crashed, so it votes to replace it.
        let _ = consensus.handle_normal_heartbeat_timeout(plane, false);
        consensus
    };
    let view = OLD_VIEW + 1;
    assert_eq!(candidate.primary_index(view), LAGGING_BACKUP);
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            candidate,
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    let svc = VsrAction::SendStartViewChange {
        view,
        group: group(),
    };
    cluster.receive(SURVIVOR, LAGGING_BACKUP, &svc);
    let do_view_change =
        |head: u64, commit: u64, untrusted_log: bool| VsrAction::SendDoViewChange {
            view,
            target: LAGGING_BACKUP,
            log_view: OLD_VIEW,
            op: head,
            commit,
            group: group(),
            suffix: suffix_all_present((commit..=head).rev().map(prepare).collect()),
            untrusted_log,
            log_scanned: true,
        };

    cluster.receive(
        RESTARTED_PRIMARY,
        LAGGING_BACKUP,
        &do_view_change(COMMITTED, COMMITTED - 1, true),
    );
    assert!(
        !cluster.replica(LAGGING_BACKUP).view_log_is_pending(),
        "an untrusted DoViewChange completed the candidate's quorum"
    );

    cluster.receive(
        SURVIVOR,
        LAGGING_BACKUP,
        &do_view_change(RECOVERED_HEAD + 1, LAGGING_HEAD, false),
    );
    assert_eq!(
        cluster
            .replica(LAGGING_BACKUP)
            .with_pending_view_log(|log| log.op_head),
        Some(RECOVERED_HEAD + 1),
        "the merge took the untrusted sender's longer log"
    );
}

fn barred(replica: u8, head: u64) -> VsrConsensus<NoopBus, LocalPipeline> {
    let consensus = restarted(replica, head, false);
    consensus.set_recovery_election_allowed(false);
    consensus
}

/// Two replicas come back barred from electing. The shard broadcasts every
/// `DoViewChange`, so each hears the other's empty vote, and answering one
/// with its own would bounce empty votes between them forever. While the
/// third replica's view change cannot complete they stay quiet and
/// `Recovering`; once it can, the group settles.
#[test]
fn given_two_barred_replicas_when_do_view_changes_are_broadcast_should_not_answer_each_other() {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            barred(LAGGING_BACKUP, LAGGING_HEAD),
            barred(SURVIVOR, RECOVERED_HEAD),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: true,
        delivered: 0,
    };

    // The electing replica's view-change traffic reaches the barred pair,
    // their votes reach only each other.
    cluster.run(TICKS, |from, to| {
        from == RESTARTED_PRIMARY || to != RESTARTED_PRIMARY
    });

    assert!(
        cluster.do_view_changes.iter().any(|delivered| {
            delivered.from != RESTARTED_PRIMARY && delivered.to != RESTARTED_PRIMARY
        }),
        "no empty vote reached the other barred replica"
    );
    for index in [LAGGING_BACKUP, SURVIVOR] {
        assert_eq!(cluster.replica(index).status(), Status::Recovering);
    }
    let quiet = cluster.delivered;
    assert!(
        quiet <= usize::try_from(TICKS).unwrap() * 8,
        "{quiet} messages in {TICKS} ticks"
    );

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
}

/// Lagging backups that never restarted, then heard a newer view and
/// probed for it. With the third replica gone nobody answers, and the
/// fallback election must treat their logs as the intact ones they are:
/// marking them untrusted would halt a group that lost only one replica.
#[test]
fn given_replicas_that_never_restarted_when_a_runtime_probe_exhausts_should_elect_trusted_without_the_third()
 {
    let plane = PlaneKind::Partitions;
    let probing = |replica: u8| {
        let mut consensus = VsrConsensus::new(
            1,
            replica,
            REPLICA_COUNT,
            group(),
            NoopBus,
            LocalPipeline::new(),
        );
        consensus.set_view(OLD_VIEW);
        consensus.set_log_view(OLD_VIEW);
        consensus.sequencer().set_sequence(COMMITTED);
        consensus.restore_commit_state(COMMITTED - 1, COMMITTED - 1);
        consensus.set_last_prepare_checksum(prepare(COMMITTED).checksum);
        consensus.set_local_dvc_suffix(suffix_all_present(
            (COMMITTED - 1..=COMMITTED).rev().map(prepare).collect(),
        ));
        consensus.set_recovered_log_complete(false);
        consensus.init();
        consensus.begin_view_probe();
        consensus
    };
    let mut cluster = Cluster {
        replicas: vec![
            probing(RESTARTED_PRIMARY),
            probing(LAGGING_BACKUP),
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |from, to| from != SURVIVOR && to != SURVIVOR);

    for index in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        let replica = cluster.replica(index);
        assert_eq!(replica.status(), Status::Normal, "replica {index} halted");
        assert!(replica.log_view() > OLD_VIEW);
        assert!(!replica.has_untrusted_log());
    }
    assert!(
        cluster
            .do_view_changes
            .iter()
            .all(|delivered| !delivered.untrusted_log)
    );
}

/// The two continuing replicas of a settled view probe at runtime with the
/// third gone. Both restarted earlier on logs that may lack acknowledged
/// ops, but a settled view vouched for them since, so the election must
/// treat their logs as trusted rather than halt.
fn assert_runtime_probe_elects_trusted_without_survivor(cluster: &mut Cluster) {
    let settled_view = cluster.replica(RESTARTED_PRIMARY).view();
    for index in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        cluster.replica(index).begin_view_probe();
    }
    let elected_from = cluster.do_view_changes.len();

    cluster.run(TICKS, |from, to| from != SURVIVOR && to != SURVIVOR);

    for index in [RESTARTED_PRIMARY, LAGGING_BACKUP] {
        let replica = cluster.replica(index);
        assert_eq!(replica.status(), Status::Normal, "replica {index} halted");
        assert!(replica.log_view() > settled_view);
        assert!(!replica.has_untrusted_log());
    }
    assert!(
        cluster.do_view_changes[elected_from..]
            .iter()
            .all(|delivered| !delivered.untrusted_log),
        "a replica that settled after its restart still marked its log untrusted"
    );
}

/// Restarted replicas whose probe a live primary answers adopt its
/// `StartView`, which vouches for their logs. A later runtime probe that
/// exhausts with that primary gone must elect them trusted.
#[test]
fn given_restarted_replicas_that_adopted_a_start_view_when_a_runtime_probe_exhausts_should_elect_trusted_without_the_third()
 {
    const SETTLED_VIEW: u32 = OLD_VIEW + 2;
    let plane = PlaneKind::Partitions;
    let mut primary = VsrConsensus::new(
        1,
        SURVIVOR,
        REPLICA_COUNT,
        group(),
        NoopBus,
        LocalPipeline::new(),
    );
    primary.set_view(SETTLED_VIEW);
    primary.set_log_view(SETTLED_VIEW);
    primary.sequencer().set_sequence(COMMITTED);
    primary.restore_commit_state(COMMITTED - 1, COMMITTED - 1);
    primary.set_last_prepare_checksum(prepare(COMMITTED).checksum);
    primary.set_local_dvc_suffix(suffix_all_present(
        (COMMITTED - 1..=COMMITTED).rev().map(prepare).collect(),
    ));
    primary.init();
    assert!(primary.is_primary());
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            restarted(LAGGING_BACKUP, COMMITTED, false),
            primary,
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
    assert_eq!(cluster.replica(SURVIVOR).view(), SETTLED_VIEW);
    assert!(
        cluster.do_view_changes.is_empty(),
        "the probe was not answered"
    );
    assert_runtime_probe_elects_trusted_without_survivor(&mut cluster);
}

/// A full restart settles on untrusted logs once every replica reports: one
/// continuing replica starts the view as its primary, the other adopts its
/// `StartView`. A later runtime probe that exhausts with the third gone must
/// elect both trusted.
#[test]
fn given_full_restart_that_settled_when_a_runtime_probe_exhausts_should_elect_trusted_without_the_third()
 {
    let plane = PlaneKind::Partitions;
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, COMMITTED, false),
            restarted(LAGGING_BACKUP, COMMITTED, false),
            restarted(SURVIVOR, COMMITTED, false),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };

    cluster.run(TICKS, |_, _| true);

    cluster.assert_settled(COMMITTED);
    assert!(
        cluster
            .do_view_changes
            .iter()
            .any(|delivered| delivered.untrusted_log),
        "the full restart elected without marking its logs"
    );
    assert!(
        [RESTARTED_PRIMARY, LAGGING_BACKUP]
            .iter()
            .any(|index| cluster.replica(*index).is_primary()),
        "the settled primary is the replica the runtime probe leaves out"
    );
    assert_runtime_probe_elects_trusted_without_survivor(&mut cluster);
}

/// An untrusted candidate can learn its view from a peer's `DoViewChange`
/// before enough `StartViewChange`s arrive to send its own. The vote it
/// records for itself must still say untrusted, so one trusted peer is not
/// a trusted quorum and it waits for every replica.
#[test]
fn given_untrusted_candidate_when_a_peer_do_view_change_brings_it_into_the_view_should_record_its_own_vote_untrusted()
 {
    let plane = PlaneKind::Partitions;
    let candidate = restarted(LAGGING_BACKUP, LAGGING_HEAD, false);
    while candidate.status() == Status::Recovering {
        advance_and_tick(&candidate, plane);
    }
    assert!(candidate.has_untrusted_log());
    let view = (candidate.view() + 1..=candidate.view() + u32::from(REPLICA_COUNT))
        .find(|view| candidate.primary_index(*view) == LAGGING_BACKUP)
        .expect("every replica leads one of any run of replica-count views");
    let mut cluster = Cluster {
        replicas: vec![
            restarted(RESTARTED_PRIMARY, RECOVERED_HEAD, false),
            candidate,
            survivor_voting_alone(plane),
        ],
        plane,
        do_view_changes: Vec::new(),
        broadcast_do_view_changes: false,
        delivered: 0,
    };
    let do_view_change =
        |head: u64, commit: u64, untrusted_log: bool| VsrAction::SendDoViewChange {
            view,
            target: LAGGING_BACKUP,
            log_view: OLD_VIEW,
            op: head,
            commit,
            group: group(),
            suffix: suffix_all_present((commit..=head).rev().map(prepare).collect()),
            untrusted_log,
            log_scanned: true,
        };

    cluster.receive(
        SURVIVOR,
        LAGGING_BACKUP,
        &do_view_change(COMMITTED, COMMITTED - 1, false),
    );
    let candidate = cluster.replica(LAGGING_BACKUP);
    assert_eq!(candidate.view(), view);
    assert!(
        candidate.dvc_quorum()[usize::from(LAGGING_BACKUP)]
            .as_ref()
            .expect("the candidate recorded its own vote")
            .untrusted_log
    );
    assert!(
        !candidate.view_log_is_pending(),
        "one trusted peer completed a quorum with the candidate's untrusted log"
    );

    cluster.receive(
        RESTARTED_PRIMARY,
        LAGGING_BACKUP,
        &do_view_change(RECOVERED_HEAD, RECOVERED_HEAD - 1, true),
    );
    assert_eq!(
        cluster
            .replica(LAGGING_BACKUP)
            .with_pending_view_log(|log| log.op_head),
        Some(COMMITTED)
    );
}

/// A barred replica rejects older views and votes for its own view and
/// newer views so recovery elections remain live.
#[test]
fn given_barred_replica_when_view_change_arrives_should_reject_older_and_accept_own_view() {
    let plane = PlaneKind::Partitions;
    let barred = barred(SURVIVOR, COMMITTED);
    let older = OLD_VIEW - 2;
    let led = OLD_VIEW + 2;
    assert_ne!(barred.primary_index(older), SURVIVOR);
    assert_eq!(barred.primary_index(led), SURVIVOR);
    for (view, votes) in [
        (older, false),
        (OLD_VIEW, true),
        (OLD_VIEW + 1, true),
        (led, true),
    ] {
        let svc = message(0, |header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = 1;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.replica = RESTARTED_PRIMARY;
            header.view = view;
            header.group = group();
        });
        let actions = barred.handle_start_view_change(plane, svc.header());
        assert_eq!(
            actions.iter().any(VsrAction::is_empty_vote),
            votes,
            "view {view}: {actions:?}"
        );
        assert_eq!(barred.status(), Status::Recovering);
        assert_eq!(barred.view(), OLD_VIEW);
    }
}

/// A fenced replica votes its suffix as its journal holds it. A header it
/// cannot serve stays a header, so the merge reads it as a position on the
/// op and can start a view without an op that no replica can serve.
#[test]
fn given_a_fenced_replica_with_a_header_it_cannot_serve_when_it_votes_should_keep_the_header() {
    let consensus = restarted(SURVIVOR, COMMITTED, true);
    consensus.set_local_dvc_suffix(DvcSuffix::new(
        vec![prepare(COMMITTED), prepare(COMMITTED - 1)],
        0,
        0b10,
    ));
    consensus.begin_storage_recovery();

    let VsrAction::SendDoViewChange {
        suffix,
        untrusted_log,
        ..
    } = consensus.build_do_view_change(RESTARTED_PRIMARY)
    else {
        panic!("a vote is a DoViewChange");
    };

    assert!(untrusted_log);
    assert_eq!(suffix.valid_header_at(0), Some(&prepare(COMMITTED)));
    assert!(!suffix.offers_body(0));
    assert!(suffix.offers_body(1));
}

/// A metadata WAL that no history certificate binds keeps its replica out of
/// the probe-exhaustion election. A fenced replica votes untrusted anyway,
/// so it elects, or a group whose other voter is fenced too never reaches
/// every replica reporting.
#[test]
fn given_an_unproven_metadata_wal_when_its_probe_goes_unanswered_should_elect_only_while_fenced() {
    for fenced in [true, false] {
        let consensus = unproven_metadata_replica(fenced);
        let actions: Vec<_> = (0..TICKS)
            .take_while(|_| consensus.status() == Status::Recovering)
            .flat_map(|_| advance_and_tick(&consensus, PlaneKind::Metadata))
            .collect();

        let elected = actions
            .iter()
            .any(|action| matches!(action, VsrAction::SendStartViewChange { .. }));
        assert_eq!(elected, fenced, "fenced {fenced}: {actions:?}");
        if fenced {
            assert_eq!(consensus.status(), Status::ViewChange);
            assert!(consensus.advertises_untrusted_log());
        } else {
            assert_eq!(consensus.status(), Status::Recovering);
        }
    }
}

/// A metadata replica restarted on a WAL with no history certificate. When
/// `fenced`, both peers bounded its view as they answer a restarted voter.
fn unproven_metadata_replica(fenced: bool) -> VsrConsensus<NoopBus, LocalPipeline> {
    const INCARNATION: u128 = 7;
    let mut consensus = VsrConsensus::new(
        1,
        LAGGING_BACKUP,
        REPLICA_COUNT,
        METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.set_incarnation(INCARNATION);
    consensus.restore_view(ViewRestore {
        durable_view: Some((OLD_VIEW, OLD_VIEW)),
        view_fallback: None,
        seed_view: None,
    });
    consensus.join(JoinMode::ProbeAsBackup {
        await_state_transfer: false,
    });
    if fenced {
        consensus.require_recovery_view();
    }
    consensus.sequencer().set_sequence(LAGGING_HEAD);
    consensus.restore_history(
        HistoryRecovery::Unproven,
        (LAGGING_HEAD, prepare(LAGGING_HEAD).checksum),
        None,
    );
    consensus.mark_storage_recovery_durable(fenced);
    if fenced {
        for peer in [RESTARTED_PRIMARY, SURVIVOR] {
            consensus.record_recovery_view(RecoveryReply {
                member: peer,
                view: OLD_VIEW,
                trusted: true,
                history: crate::CopyHistory::Recorded,
                unserved: false,
                retired: 0,
            });
        }
        assert!(!consensus.awaits_recovery_view());
    }
    assert!(!consensus.recovery_election_allowed());
    assert!(!consensus.needs_superblock_persist());
    consensus
}
