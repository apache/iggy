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

//! Metadata state transfer installs that a fault cuts short or that meet a
//! log of an older view, each driven through a real cluster.

use super::membership_growth_tests::{
    admit_and_bind, drive_membership, drive_voters, streams, wait,
};
use super::metadata_read_frontier_tests::commit_write;
use super::partition_repair_driver_tests::step_until_true;
use super::stale_prepare_commit_tests::isolate;
use super::tests::ordered_checkpointing_sim;
use super::*;
use consensus::{BootstrapPhase, Sequencer, Status};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, WireClusterAction, WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{Operation, PrepareHeader, WireEncode};
use journal::Journal;
use metadata::impls::metadata::StreamsFrontend;
use packet::{Packet, ProcessId};
use std::collections::BTreeSet;

const STEPS_PER_CREATE: usize = 40;
/// The most creates that a setup loop sends before it fails.
const SETUP_CREATES: usize = 200;
const RECOVERY_STEPS: u32 = 20_000;

/// The running replica of `replicas` that leads a view in normal status.
fn normal_primary(sim: &Simulator, replicas: &[u8]) -> Option<u8> {
    replicas.iter().copied().find(|replica| {
        !sim.is_crashed(*replica)
            && sim
                .metadata_consensus(usize::from(*replica))
                .is_some_and(|consensus| {
                    consensus.is_primary() && consensus.status() == Status::Normal
                })
    })
}

/// Whether a create of stream `name` from `client` gets a reply. The request
/// goes again to the running primary of `replicas` every 500 steps, since a
/// view change can drop it.
fn create_replies(sim: &mut Simulator, client: &SimClient, replicas: &[u8], name: &str) -> bool {
    let request = client.create_stream(name);
    let request_id = request.header().request;
    for _ in 0..RECOVERY_STEPS / 500 {
        if let Some(primary) = normal_primary(sim, replicas) {
            sim.submit_request(
                client.client_id(),
                primary,
                request.deep_copy().into_generic(),
            );
        }
        if (0..500).any(|_| {
            sim.step().iter().any(|reply| {
                reply.header().client == client.client_id()
                    && reply.header().request == request_id
                    && committed_ok(reply)
            })
        }) {
            return true;
        }
    }
    false
}

/// A refusal echoes the client and request ids too, so only a committed
/// success proves that the group committed the create.
fn committed_ok(reply: &Message<ReplyHeader>) -> bool {
    reply.header().has_committed_result()
        && iggy_binary_protocol::result_code(reply.body()) == Some(0)
}

fn create_stream(sim: &mut Simulator, client: &SimClient, via: u8, name: &str) {
    sim.submit_request(
        client.client_id(),
        via,
        client.create_stream(name).into_generic(),
    );
    for _ in 0..STEPS_PER_CREATE {
        sim.step();
    }
}

/// Create streams named after `prefix` through `via` while `pending` holds,
/// numbered on from `sequence`. Fails with the commit point of `watched`
/// when it still holds after [`SETUP_CREATES`] creates.
fn create_while(
    sim: &mut Simulator,
    client: &SimClient,
    via: u8,
    prefix: &str,
    sequence: &mut usize,
    watched: u8,
    pending: impl Fn(&Simulator) -> bool,
) {
    for created in 0..=SETUP_CREATES {
        if !pending(sim) {
            return;
        }
        assert!(
            created < SETUP_CREATES,
            "replica {watched} stopped at commit {} after {created} {prefix} creates",
            metadata_commit(sim, watched)
        );
        create_stream(sim, client, via, &format!("{prefix}-{sequence}"));
        *sequence += 1;
    }
}

/// One create of a stream named after `prefix` from each of `writers`,
/// submitted through `via` without waiting.
fn submit_creates(sim: &mut Simulator, via: u8, writers: &[SimClient], prefix: &str) {
    for (index, writer) in writers.iter().enumerate() {
        sim.submit_request(
            writer.client_id(),
            via,
            writer
                .create_stream(&format!("{prefix}-{index}"))
                .into_generic(),
        );
    }
}

fn metadata_commit(sim: &Simulator, replica: u8) -> u64 {
    sim.metadata_consensus(usize::from(replica))
        .map_or(0, consensus::VsrConsensus::commit_min)
}

fn snapshot_floor(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .snapshot_op()
}

/// The op of the checkpoint that `replica`'s superblock pairs, `0` before
/// one is durable.
fn checkpoint_op(sim: &Simulator, replica: u8) -> u64 {
    sim.replicas[usize::from(replica)]
        .superblock
        .read_latest_sync()
        .and_then(|record| consensus::VsrState::try_from(record.as_slice()).ok())
        .map_or(0, |state| state.checkpoint_op)
}

/// A backup missed the op above its commit point, which the group then
/// trimmed, and an entry below the snapshot that it fetches does not read
/// back. The install rewrites the WAL, and that rewrite must not read back
/// the entries that the snapshot replaces.
#[test]
fn given_a_damaged_entry_below_the_snapshot_when_installing_should_catch_up() {
    const PRIMARY: u8 = 0;
    const DONOR: u8 = 1;
    const LAGGING: u8 = 2;
    /// The lagging replica's lowest missing op, which no repair brings back.
    const HOLE: u64 = 13;
    /// Past the donor's checkpoint at op 16 and the entries above it that the
    /// lagging replica journals.
    const HEAD: u64 = 24;
    fn hide_hole(packet: &Packet) -> bool {
        metadata_prepare(packet).is_some_and(|header| header.op == HOLE)
    }
    /// Until the view changes, nobody tells it that the hole is evicted.
    fn hide_hole_and_eviction(packet: &Packet) -> bool {
        hide_hole(packet) || packet.message.header().command == Command::RangeEvicted
    }

    // One already applied, one that the snapshot replaces.
    for damaged in [HOLE - 1, HOLE + 1] {
        let (mut sim, client, _directory) = ordered_checkpointing_sim(3, 0x5EED_1659);
        let mut sequence = 0;
        create_while(
            &mut sim,
            &client,
            PRIMARY,
            "warm",
            &mut sequence,
            LAGGING,
            |sim| metadata_commit(sim, LAGGING) < HOLE - 1,
        );
        for peer in [PRIMARY, DONOR] {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) =
                Some(hide_hole_and_eviction);
        }
        // A backup drops a prepare above its gap, so the ops past the hole
        // reach the lagging replica only through repair, before the donor
        // trims them.
        create_while(
            &mut sim,
            &client,
            PRIMARY,
            "past",
            &mut sequence,
            PRIMARY,
            |sim| metadata_commit(sim, PRIMARY) <= HOLE,
        );
        assert!(
            step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
                journaled(sim, LAGGING, HOLE + 1).is_some()
            }),
            "the lagging replica never repaired the ops above the hole"
        );
        while snapshot_floor(&sim, DONOR) < HOLE || metadata_commit(&sim, PRIMARY) < HEAD {
            assert!(sequence < 200, "the donor never trimmed the hole");
            create_stream(&mut sim, &client, PRIMARY, &format!("trim-{sequence}"));
            sequence += 1;
        }
        assert_eq!(metadata_commit(&sim, LAGGING), HOLE - 1);
        // An install from that checkpoint must remove what the lagging
        // replica journaled above it, so it rewrites the WAL.
        assert!(journaled(&sim, LAGGING, checkpoint_op(&sim, DONOR)).is_some());
        let journal = &sim.replicas[usize::from(LAGGING)].metadata_journal;
        assert!(journal.forget_body(damaged));
        journal.verify_kept_bodies();

        let head = metadata_commit(&sim, PRIMARY);
        sim.replica_crash(PRIMARY);
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(DONOR), ProcessId::Replica(LAGGING)) =
            Some(hide_hole);
        assert!(
            step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
                metadata_commit(sim, LAGGING) >= head
            }),
            "with op {damaged} damaged, the lagging replica stayed at op {} below {head}, \
             installs {:?}",
            metadata_commit(&sim, LAGGING),
            sim.transfer_history.metadata_counts(LAGGING)
        );
        // The group of two needs the lagging replica's ack.
        let request = client.create_stream("with-one-voter-down");
        let request_id = request.header().request;
        sim.submit_request(client.client_id(), DONOR, request.into_generic());
        assert!(
            (0..RECOVERY_STEPS).any(|_| {
                sim.step().iter().any(|reply| {
                    reply.header().client == client.client_id()
                        && reply.header().request == request_id
                        && committed_ok(reply)
                })
            }),
            "with op {damaged} damaged, a create got no committed reply"
        );
    }
}

/// The receiver of [`ReplacedEntry`].
const RECEIVER: u8 = 4;
const OLD_PRIMARY: u8 = 0;
const MAJORITY: [u8; 3] = [1, 2, 3];
/// The op that the majority of [`ReplacedEntry`] checkpoints at, with an
/// 80-slot journal.
const SNAPSHOT_OP: u64 = 16;

/// A backup that missed the last commits of view 0 journals an op that only
/// the old primary prepared. The majority commits another prepare at that op
/// in view 1 and checkpoints there. The backup, still in view 0, installs
/// that checkpoint and must not keep its own entry at the snapshot op, which
/// the committed op above it does not chain to.
#[test]
fn given_a_replaced_entry_at_the_snapshot_op_when_installing_from_a_newer_view_should_catch_up() {
    let mut cluster = ReplacedEntry::new();
    cluster.sim.replica_crash(OLD_PRIMARY);
    split(&mut cluster.sim, &[RECEIVER], &MAJORITY, true);
    cluster.assert_receiver_catches_up();
    cluster.assert_create_with_two_voters_down();
}

/// As above, but the WAL cut of the install fails after its superblock
/// write, and the receiver restarts before a new transfer finishes the cut.
/// The restart must not keep the replaced entry at the snapshot op either.
#[test]
fn given_an_install_whose_wal_cut_failed_when_the_receiver_restarts_should_catch_up() {
    let mut cluster = ReplacedEntry::new();
    isolate(&mut cluster.sim, OLD_PRIMARY, true);
    cluster.sim.replicas[usize::from(RECEIVER)]
        .metadata_journal
        .fail_next_truncate();
    split(&mut cluster.sim, &[RECEIVER], &MAJORITY, true);
    assert!(
        step_until_true(&mut cluster.sim, RECOVERY_STEPS, |sim| {
            checkpoint_op(sim, RECEIVER) == SNAPSHOT_OP
        }),
        "the receiver never recorded the snapshot"
    );
    cluster.sim.replica_crash(RECEIVER);
    // A restart waits for the probe answer of every voter.
    isolate(&mut cluster.sim, OLD_PRIMARY, false);
    let primary = cluster.primary;
    assert!(
        step_until_true(&mut cluster.sim, RECOVERY_STEPS, |sim| {
            metadata_commit(sim, OLD_PRIMARY) >= metadata_commit(sim, primary)
        }),
        "the old primary never caught up"
    );
    cluster.sim.replica_restart(RECEIVER);
    // The server opens the WAL with the checkpoint as its floor.
    cluster
        .sim
        .stamp_metadata_snapshot(usize::from(RECEIVER), SNAPSHOT_OP);
    cluster.assert_receiver_catches_up();
    cluster.sim.replica_crash(OLD_PRIMARY);
    cluster.assert_create_with_two_voters_down();
}

/// A backup that never gets a metadata prepare falls behind the checkpoints
/// of the others and installs one of them. Its WAL ends below the snapshot
/// op, so the durable install removes every entry, and the backup restarts
/// before the tail above the snapshot reaches it. The restart must resume
/// its head and commit point at the checkpoint, as the server boot does, not
/// at the empty WAL.
#[test]
fn given_an_install_that_emptied_the_wal_when_the_receiver_restarts_should_resume_at_the_checkpoint()
 {
    const PRIMARY: u8 = 0;
    const DONOR: u8 = 1;
    const LAGGING: u8 = 2;
    fn hide_prepares(packet: &Packet) -> bool {
        metadata_prepare(packet).is_some()
    }

    let (mut sim, client, _directory) = ordered_checkpointing_sim(3, 0x5EED_1671);
    let mut sequence = 0;
    create_while(
        &mut sim,
        &client,
        PRIMARY,
        "warm",
        &mut sequence,
        LAGGING,
        |sim| metadata_commit(sim, LAGGING) < 3,
    );
    assert_eq!(checkpoint_op(&sim, LAGGING), 0);
    for peer in [PRIMARY, DONOR] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) =
            Some(hide_prepares);
    }
    create_while(
        &mut sim,
        &client,
        PRIMARY,
        "past",
        &mut sequence,
        LAGGING,
        |sim| checkpoint_op(sim, LAGGING) == 0,
    );
    let checkpoint = checkpoint_op(&sim, LAGGING);
    let journal = &sim.replicas[usize::from(LAGGING)].metadata_journal;
    assert!(
        journal.last_op().is_none(),
        "the install kept the WAL through op {:?} under its checkpoint {checkpoint}",
        journal.last_op()
    );

    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);

    let consensus = sim
        .metadata_consensus(usize::from(LAGGING))
        .expect("the restarted backup runs metadata consensus");
    assert_eq!(
        (
            consensus.commit_min(),
            consensus.sequencer().current_sequence()
        ),
        (checkpoint, checkpoint)
    );
    for peer in [PRIMARY, DONOR] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = None;
    }
    let head = metadata_commit(&sim, PRIMARY);
    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
            metadata_commit(sim, LAGGING) >= head
        }),
        "the backup stayed at op {} below {head}",
        metadata_commit(&sim, LAGGING)
    );
}

/// The cluster of the replaced-entry tests, five replicas up to the moment
/// when [`RECEIVER`] can fetch the majority's checkpoint.
struct ReplacedEntry {
    sim: Simulator,
    client: SimClient,
    primary: u8,
    stale: PrepareHeader,
    _directory: tempfile::TempDir,
}

impl ReplacedEntry {
    fn new() -> Self {
        const REPLICAS: u8 = 5;
        /// The receiver's lowest missing op, which no repair brings back.
        const HOLE: u64 = 12;
        const HEAD: u64 = 20;
        fn hide_hole(packet: &Packet) -> bool {
            metadata_prepare(packet).is_some_and(|header| header.op == HOLE)
        }

        let directory = tempfile::tempdir().expect("a directory for the snapshots");
        let client = SimClient::new(1);
        let mut sim = Simulator::with_checkpoints(
            usize::from(REPLICAS),
            std::iter::once(client.client_id()),
            packet::PacketSimulatorOptions {
                node_count: REPLICAS,
                client_count: 1,
                seed: 0x5EED_1667,
                ordered: true,
                ..packet::PacketSimulatorOptions::default()
            },
            false,
            directory.path(),
        );
        sim.set_metadata_journal_slots(80);
        sim.register_client_with_primary(&client);
        let mut sequence = 0;
        create_while(
            &mut sim,
            &client,
            OLD_PRIMARY,
            "warm",
            &mut sequence,
            RECEIVER,
            |sim| metadata_commit(sim, RECEIVER) < HOLE - 1,
        );
        for peer in std::iter::once(OLD_PRIMARY).chain(MAJORITY) {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(RECEIVER)) =
                Some(hide_hole);
        }
        create_while(
            &mut sim,
            &client,
            OLD_PRIMARY,
            "hole",
            &mut sequence,
            OLD_PRIMARY,
            |sim| metadata_commit(sim, OLD_PRIMARY) < SNAPSHOT_OP - 1,
        );
        assert_eq!(metadata_commit(&sim, OLD_PRIMARY), SNAPSHOT_OP - 1);
        // A backup drops a prepare above its gap, so the ops past the hole
        // reach the receiver only through repair.
        assert!(
            step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
                journaled(sim, RECEIVER, SNAPSHOT_OP - 1).is_some()
            }),
            "the receiver never repaired the ops above the hole"
        );
        assert_eq!(metadata_commit(&sim, RECEIVER), HOLE - 1);

        split(&mut sim, &[OLD_PRIMARY, RECEIVER], &MAJORITY, false);
        create_stream(&mut sim, &client, OLD_PRIMARY, "minority");
        let stale = journaled(&sim, RECEIVER, SNAPSHOT_OP).expect("the minority's op");

        assert!(
            step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
                sim.metadata_primary_index()
                    .is_some_and(|primary| MAJORITY.contains(&primary))
            }),
            "the majority never elected a primary"
        );
        let primary = sim
            .metadata_primary_index()
            .expect("the majority's primary");
        create_while(
            &mut sim,
            &client,
            primary,
            "majority",
            &mut sequence,
            primary,
            |sim| metadata_commit(sim, primary) < HEAD,
        );
        assert_eq!(checkpoint_op(&sim, primary), SNAPSHOT_OP);
        let committed = journaled(&sim, primary, SNAPSHOT_OP + 1).expect("the committed op");
        assert_ne!(committed.parent, stale.checksum);
        Self {
            sim,
            client,
            primary,
            stale,
            _directory: directory,
        }
    }

    fn assert_receiver_catches_up(&mut self) {
        let primary = self.primary;
        assert!(
            step_until_true(&mut self.sim, RECOVERY_STEPS, |sim| {
                metadata_commit(sim, RECEIVER) >= metadata_commit(sim, primary)
            }),
            "the receiver stayed at op {} below the group's {}, installs {:?}, entry at \
             the snapshot op {:?}",
            metadata_commit(&self.sim, RECEIVER),
            metadata_commit(&self.sim, primary),
            self.sim.transfer_history.metadata_counts(RECEIVER),
            journaled(&self.sim, RECEIVER, SNAPSHOT_OP)
                .map(|header| header.checksum == self.stale.checksum)
        );
    }

    /// The group of three left needs the receiver's ack.
    fn assert_create_with_two_voters_down(&mut self) {
        self.sim.replica_crash(MAJORITY[1]);
        let request = self.client.create_stream("with-two-voters-down");
        let request_id = request.header().request;
        let client_id = self.client.client_id();
        let mut replied = false;
        for _ in 0..RECOVERY_STEPS / 500 {
            if let Some(primary) = self.sim.metadata_primary_index() {
                self.sim
                    .submit_request(client_id, primary, request.deep_copy().into_generic());
            }
            replied = (0..500).any(|_| {
                self.sim.step().iter().any(|reply| {
                    reply.header().client == client_id
                        && reply.header().request == request_id
                        && committed_ok(reply)
                })
            });
            if replied {
                break;
            }
        }
        assert!(
            replied,
            "a create with two voters down got no committed reply"
        );
    }
}

fn metadata_prepare(packet: &Packet) -> Option<PrepareHeader> {
    if !matches!(
        packet.message.header().command,
        Command::Prepare | Command::RepairPrepare
    ) {
        return None;
    }
    let header: &PrepareHeader =
        bytemuck::checked::from_bytes(&packet.message.as_slice()[..size_of::<PrepareHeader>()]);
    (header.group == server_common::sharding::METADATA_GROUP).then_some(*header)
}

fn split(sim: &mut Simulator, left: &[u8], right: &[u8], connected: bool) {
    for &from in left {
        for &to in right {
            let (from, to) = (ProcessId::Replica(from), ProcessId::Replica(to));
            sim.network.set_link_filter(from, to, connected);
            sim.network.set_link_filter(to, from, connected);
        }
    }
}

fn journaled(sim: &Simulator, replica: u8, op: u64) -> Option<PrepareHeader> {
    sim.replicas[usize::from(replica)]
        .metadata_journal
        .iter_headers_from(op)
        .into_iter()
        .find(|header| header.op == op)
}

/// A backup of view 0 installs a transfer from the primary of view 1. The
/// snapshot sits below the donor's commit point, so the client table it
/// takes is ahead of its applied state. It then leads view 2 with a commit
/// point below that table, and the ops above it need the ack of a replica
/// that asks it for a transfer. Its offer must carry the table at the op
/// that it stamps, or the requester applies those ops on a table that
/// already holds their effects.
#[test]
fn given_a_donor_whose_table_runs_ahead_when_it_offers_a_transfer_should_keep_replicas_agreeing() {
    let mut cluster = TableAhead::new();
    let table_op = cluster.commit_create_and_password_change();
    cluster.lead_view_two_below(table_op);
    cluster.assert_requester_agrees(table_op);
}

/// The cluster of the table-ahead test, five replicas with view 1 past the
/// hole of [`TableAhead::DONOR`].
struct TableAhead {
    sim: Simulator,
    writer: SimClient,
    admin: SimClient,
    _directory: tempfile::TempDir,
}

impl TableAhead {
    const REPLICAS: u8 = 5;
    const REQUESTER: u8 = 0;
    const OLD_DONOR: u8 = 1;
    /// Installs from the old donor in view 0, then leads view 2.
    const DONOR: u8 = 2;
    const BACKUPS: [u8; 2] = [3, 4];
    /// The donor's lowest missing op, which keeps it repairing in view 0.
    const HOLE: u64 = 12;

    fn new() -> Self {
        let directory = tempfile::tempdir().expect("a directory for the snapshots");
        // A session answers on the replica that it logged in through.
        let early = SimClient::new(1);
        let writer = SimClient::new(2);
        let admin = SimClient::new(3);
        let mut sim = Simulator::with_checkpoints(
            usize::from(Self::REPLICAS),
            [early.client_id(), writer.client_id(), admin.client_id()].into_iter(),
            packet::PacketSimulatorOptions {
                node_count: Self::REPLICAS,
                client_count: 3,
                seed: 0x5EED_1657,
                ordered: true,
                ..packet::PacketSimulatorOptions::default()
            },
            true,
            directory.path(),
        );
        sim.set_metadata_journal_slots(80);
        sim.shell_login(&early);
        sim.shell_login_via(&writer, Self::OLD_DONOR);
        sim.shell_login_via(&admin, Self::OLD_DONOR);
        let mut sequence = 0;
        create_while(
            &mut sim,
            &early,
            Self::REQUESTER,
            "warm",
            &mut sequence,
            Self::DONOR,
            |sim| metadata_commit(sim, Self::DONOR) < Self::HOLE - 1,
        );
        for peer in [Self::REQUESTER, Self::OLD_DONOR]
            .into_iter()
            .chain(Self::BACKUPS)
        {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(Self::DONOR)) =
                Some(Self::hide_hole);
        }
        create_stream(&mut sim, &early, Self::REQUESTER, "hole");
        assert_eq!(metadata_commit(&sim, Self::DONOR), Self::HOLE - 1);

        split(
            &mut sim,
            &[Self::REQUESTER, Self::DONOR],
            &[Self::OLD_DONOR, Self::BACKUPS[0], Self::BACKUPS[1]],
            false,
        );
        assert!(
            step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
                sim.metadata_primary_index() == Some(Self::OLD_DONOR)
            }),
            "replica {} never led view 1",
            Self::OLD_DONOR
        );
        while !std::iter::once(Self::OLD_DONOR)
            .chain(Self::BACKUPS)
            .all(|replica| {
                snapshot_floor(&sim, replica) > Self::HOLE
                    && metadata_commit(&sim, replica) > checkpoint_op(&sim, replica) + 2
            })
        {
            assert!(sequence < 400, "view 1 never trimmed the hole");
            create_stream(
                &mut sim,
                &writer,
                Self::OLD_DONOR,
                &format!("view-1-{sequence}"),
            );
            sequence += 1;
        }
        Self {
            sim,
            writer,
            admin,
            _directory: directory,
        }
    }

    /// Commits a create and a password change that ends the session of its
    /// client, with the commit point of the backups two ops below both, and
    /// returns the op of the change.
    fn commit_create_and_password_change(&mut self) -> u64 {
        let sim = &mut self.sim;
        // The backups learn each commit point only from the prepare after it.
        // The create and the password change go out together, so the prepare
        // of the change carries the commit point below both.
        for backup in Self::BACKUPS {
            *sim.network.link_drop_packet_fn(
                ProcessId::Replica(Self::OLD_DONOR),
                ProcessId::Replica(backup),
            ) = Some(Self::hide_commits);
        }
        let create = self.writer.create_stream("invoices");
        let change = self.admin.change_password(
            replica::SHELL_ROOT_USERNAME,
            replica::SHELL_ROOT_PASSWORD,
            "rotated",
        );
        let pending = [
            (self.writer.client_id(), create.header().request),
            (self.admin.client_id(), change.header().request),
        ];
        sim.submit_request(
            self.writer.client_id(),
            Self::OLD_DONOR,
            create.into_generic(),
        );
        sim.submit_request(
            self.admin.client_id(),
            Self::OLD_DONOR,
            change.into_generic(),
        );
        // An error reply commits no change, and without the password change
        // the client table never runs ahead of the applied state.
        let mut committed = Vec::with_capacity(pending.len());
        for _ in 0..STEPS_PER_CREATE * 10 {
            for reply in sim.step() {
                let key = (reply.header().client, reply.header().request);
                if pending.contains(&key) && !committed.contains(&key) && committed_ok(&reply) {
                    committed.push(key);
                }
            }
            if committed.len() == pending.len() {
                break;
            }
        }
        assert_eq!(
            committed.len(),
            pending.len(),
            "the create or the change did not commit"
        );
        let table_op = metadata_commit(sim, Self::OLD_DONOR);
        let backup_commit = Self::BACKUPS
            .iter()
            .filter_map(|backup| sim.metadata_consensus(usize::from(*backup)))
            .map(consensus::VsrConsensus::commit_max)
            .max()
            .expect("the backups run");
        assert!(
            backup_commit + 2 <= table_op,
            "the backups know commit point {backup_commit} of {table_op}"
        );
        table_op
    }

    /// [`Self::DONOR`] installs a transfer from view 1 and leads view 2 with
    /// its commit point at least two ops below `table_op`.
    fn lead_view_two_below(&mut self, table_op: u64) {
        let sim = &mut self.sim;
        isolate(sim, Self::REQUESTER, true);
        split(sim, &[Self::DONOR], &Self::BACKUPS, true);
        *sim.network.link_drop_packet_fn(
            ProcessId::Replica(Self::OLD_DONOR),
            ProcessId::Replica(Self::DONOR),
        ) = Some(Self::hide_view_one);
        split(sim, &[Self::DONOR], &[Self::OLD_DONOR], true);
        assert!(
            step_until_true(sim, RECOVERY_STEPS, |sim| {
                sim.transfer_history
                    .metadata_counts(Self::DONOR)
                    .nonempty_completions
                    > 0
            }),
            "replica {} never installed the transfer",
            Self::DONOR
        );
        sim.replica_crash(Self::OLD_DONOR);
        sim.network
            .link_filter_mut(
                ProcessId::Replica(Self::BACKUPS[1]),
                ProcessId::Replica(Self::DONOR),
            )
            .remove(Command::PrepareOk);

        assert!(
            step_until_true(sim, RECOVERY_STEPS, |sim| {
                sim.metadata_consensus(usize::from(Self::DONOR))
                    .is_some_and(|consensus| {
                        consensus.is_primary()
                            && consensus.status() == Status::Normal
                            && consensus.commit_min() == consensus.commit_max()
                    })
            }),
            "replica {} never led a caught-up view",
            Self::DONOR
        );
        let donor_commit = metadata_commit(sim, Self::DONOR);
        assert!(
            donor_commit + 2 <= table_op,
            "replica {} committed {donor_commit} of {table_op} before the offer",
            Self::DONOR
        );
    }

    /// The requester takes a transfer from [`Self::DONOR`], and every running
    /// replica ends with the same streams once `table_op` commits.
    fn assert_requester_agrees(&mut self, table_op: u64) {
        let sim = &mut self.sim;
        isolate(sim, Self::REQUESTER, false);
        assert!(
            step_until_true(sim, RECOVERY_STEPS, |sim| {
                [Self::REQUESTER, Self::DONOR]
                    .into_iter()
                    .chain(Self::BACKUPS)
                    .all(|replica| metadata_commit(sim, replica) >= table_op)
            }),
            "op {table_op} never committed on every running replica"
        );
        assert!(
            sim.transfer_history
                .metadata_counts(Self::REQUESTER)
                .nonempty_completions
                > 0
        );
        let expected = stream_names(sim, Self::DONOR);
        assert!(expected.contains("invoices"));
        for replica in std::iter::once(Self::REQUESTER).chain(Self::BACKUPS) {
            assert_eq!(
                stream_names(sim, replica),
                expected,
                "replica {replica} holds other streams than replica {}",
                Self::DONOR
            );
        }
    }

    fn hide_hole(packet: &Packet) -> bool {
        metadata_prepare(packet).is_some_and(|header| header.op == Self::HOLE)
    }

    fn hide_commits(packet: &Packet) -> bool {
        matches!(
            packet.message.header().command,
            Command::Commit | Command::PrepareProgress
        )
    }

    fn hide_view_one(packet: &Packet) -> bool {
        Self::hide_hole(packet)
            || Self::hide_commits(packet)
            || packet.message.header().command == Command::StartView
    }
}

fn stream_names(sim: &Simulator, replica: u8) -> BTreeSet<String> {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .iter()
                .map(|(_, stream)| stream.name.to_string())
                .collect()
        })
}

/// The primary of epoch 0 is cut off with writes in flight and restarts.
/// The others promote a learner and checkpoint past the cut, and the stale
/// voter installs that checkpoint over its dead suffix. It must enter epoch
/// 1, or the group of four loses its quorum with one more voter down.
#[test]
fn given_a_dead_suffix_above_the_snapshot_when_installing_from_a_newer_epoch_should_enter_it() {
    const STALE: u8 = 0;
    const LEARNER: u8 = 3;
    const WRITERS: u128 = 24;
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let client = SimClient::new(4_321);
    let writers: Vec<SimClient> = (5_000..5_000 + WRITERS).map(SimClient::new).collect();
    let mut sim = voters_with_learner(directory.path(), &client, &writers, LEARNER);
    commit_write(
        &mut sim,
        client.client_id(),
        STALE,
        client.create_stream("warm"),
    );

    split(&mut sim, &[STALE], &[1, 2, LEARNER], false);
    let applied = metadata_commit(&sim, STALE);
    submit_creates(&mut sim, STALE, &writers, "dead");
    let dead_head = applied + u64::try_from(WRITERS).expect("a count");
    wait(&mut sim, |sim| {
        sim.replicas[usize::from(STALE)].metadata_journal.last_op() >= Some(dead_head)
    });
    sim.replica_crash(STALE);
    sim.replica_restart(STALE);
    drive_membership(&sim, STALE);

    // A new primary takes requests once it committed the log of its view.
    wait(&mut sim, |sim| {
        normal_primary(sim, &[1, 2]).is_some_and(|leader| {
            sim.metadata_consensus(usize::from(leader))
                .is_some_and(|group| group.commit_min() == group.sequencer().current_sequence())
        })
    });
    let leader = normal_primary(&sim, &[1, 2]).expect("a primary of the others");
    let promotion = manage_via(
        &mut sim,
        &client,
        leader,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: vec![LEARNER],
            primary_node: leader,
        }),
    );
    let cut = applied_cut(&mut sim, leader, promotion);
    assert!(cut < dead_head, "the cut {cut} is not below the dead head");
    wait(&mut sim, |sim| {
        [1, 2, LEARNER].iter().all(|node| epoch(sim, *node) == 1)
    });
    sim.set_metadata_journal_slots(80);
    let mut sequence = 0;
    while [1, 2, LEARNER]
        .iter()
        .any(|node| snapshot_floor(&sim, *node) <= cut)
    {
        assert!(sequence < 200, "the target never checkpointed past the cut");
        let leader = normal_primary(&sim, &[1, 2, LEARNER]).expect("a target primary");
        commit_write(
            &mut sim,
            client.client_id(),
            leader,
            client.create_stream(&format!("filler-{sequence}")),
        );
        sequence += 1;
    }

    split(&mut sim, &[STALE], &[1, 2, LEARNER], true);
    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| epoch(sim, STALE) == 1),
        "the stale voter stayed in epoch 0 with its commit at {}, its sequencer at {} and \
         its floor at {}",
        metadata_commit(&sim, STALE),
        sim.metadata_consensus(usize::from(STALE))
            .map_or(0, |consensus| consensus.sequencer().current_sequence()),
        snapshot_floor(&sim, STALE)
    );

    // An entered voter probes every other voter for the view before it
    // acknowledges again.
    assert!(
        step_until_true(&mut sim, RECOVERY_STEPS, |sim| {
            let leader = normal_primary(sim, &[1, 2, LEARNER]);
            sim.metadata_consensus(usize::from(STALE))
                .is_some_and(|group| {
                    group.is_normal()
                        && group.recovery_view_awaited() == 0
                        && leader.is_some_and(|leader| {
                            group.commit_min() >= metadata_commit(sim, leader)
                        })
                })
        }),
        "the stale voter never settled in epoch 1"
    );
    let leader = normal_primary(&sim, &[1, 2, LEARNER]).expect("a target primary");
    sim.replica_crash(leader);
    assert!(
        create_replies(
            &mut sim,
            &client,
            &[STALE, 1, 2, LEARNER],
            "with-the-primary-down"
        ),
        "a create with the target primary down got no reply"
    );
}

/// Three voters of epoch 0 with static disks, `client` and `writers`
/// registered, and `learner` started.
fn voters_with_learner(
    directory: &std::path::Path,
    client: &SimClient,
    writers: &[SimClient],
    learner: u8,
) -> Simulator {
    let mut sim = Simulator::with_checkpoints(
        3,
        std::iter::once(client.client_id()).chain(writers.iter().map(SimClient::client_id)),
        packet::PacketSimulatorOptions {
            node_count: 5,
            client_count: u8::try_from(writers.len() + 1).expect("a client count"),
            seed: 0x5EED_1653,
            ordered: true,
            ..packet::PacketSimulatorOptions::default()
        },
        false,
        directory,
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(client);
    for writer in writers {
        sim.register_client_with_primary(writer);
    }
    wait(&mut sim, |sim| {
        (0..3).all(|node| streams(sim, 0).static_binding(node).is_some())
    });
    drive_voters(&sim);
    start_learner(&mut sim, client, learner);
    sim
}

fn start_learner(sim: &mut Simulator, client: &SimClient, node: u8) {
    let _admission = admit_and_bind(sim, client, node);
    let voter = &sim.replicas[0];
    let system_root = voter
        .data_dir
        .as_ref()
        .and_then(|_| voter.system_path.parent())
        .map(std::path::Path::to_path_buf);
    sim.start_replica(1, system_root.as_deref(), false);
    drive_membership(sim, node);
}

/// A cluster change through `leader`, which the simulator does not find
/// while a cut off replica still claims the old view.
fn manage_via(
    sim: &mut Simulator,
    client: &SimClient,
    leader: u8,
    action: WireClusterAction,
) -> u64 {
    let request = ManageClusterRequest {
        request_id: 10,
        expected_revision: streams(sim, usize::from(leader)).cluster_revision(),
        action,
    };
    commit_write(
        sim,
        client.client_id(),
        leader,
        client.build_request(Operation::ManageCluster, &request.to_bytes()),
    )
}

/// The cut op of transition `operation` once `node` applied it.
fn applied_cut(sim: &mut Simulator, node: u8, operation: u64) -> u64 {
    let cut = |sim: &Simulator| match streams(sim, usize::from(node))
        .cluster_state()
        .metadata_transitions
        .get(&operation)?
        .phase
    {
        BootstrapPhase::Cut { cut_op, .. } | BootstrapPhase::Confirmed { cut_op, .. } => {
            Some(cut_op)
        }
        BootstrapPhase::Authorized | BootstrapPhase::Cancelled => None,
    };
    wait(sim, |sim| cut(sim).is_some());
    cut(sim).expect("the applied cut")
}

fn epoch(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, consensus::VsrConsensus::configuration_epoch)
}
