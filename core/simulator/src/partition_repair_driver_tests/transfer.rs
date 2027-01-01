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

use std::cell::Cell;
use std::hash::{DefaultHasher, Hash, Hasher};

use consensus::ChunkProgress;
use iggy_binary_protocol::{
    AckLevel, KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, RequestStateTransferHeader,
    StateChunkHeader, StateTransferTargetHeader,
};
use iggy_common::{IggyExpiry, IggyTimestamp};
use partitions::{PreparedPrimaryTransfer, PrimaryTransferOrigin};

use super::*;
use crate::metadata_read_frontier_tests::partition_fresh;
use crate::storage::StoragePhase;

const OFFSETS: [(u8, u64); 3] = [
    (KIND_CONSUMER, 1),
    (KIND_CONSUMER_GROUP, 2),
    (KIND_EXTERNAL_GROUP, 1_000),
];

#[test]
fn given_a_lost_partition_when_peers_trimmed_the_prefix_should_install_and_serve_the_full_history()
{
    for suffix in [None, Some(b"above-the-target".as_slice())] {
        let run = transfer_lost_partition(suffix);
        assert_eq!(
            transfer_lost_partition(suffix),
            run,
            "seeded replay changed with suffix {suffix:?}"
        );
    }
}

fn transfer_lost_partition(suffix: Option<&'static [u8]>) -> (u64, u64, Vec<TransferRecord>) {
    const SEGMENT_BYTES: usize = 320 * 1024;
    thread_local! {
        static PARTITION_REPAIRS: Cell<u64> = const { Cell::new(0) };
    }
    /// Observer, not a fault: counts the prepares repaired into the partition
    /// group and passes every packet through. The restarted receiver repairs
    /// its metadata log too, at a point that depends on the whole schedule.
    fn count_partition_repairs(packet: &Packet) -> bool {
        if packet.message.header().command == Command::RepairPrepare {
            let header: &PrepareHeader = bytemuck::checked::from_bytes(
                &packet.message.as_slice()[..size_of::<PrepareHeader>()],
            );
            if header.group != METADATA_GROUP {
                PARTITION_REPAIRS.set(PARTITION_REPAIRS.get() + 1);
            }
        }
        false
    }

    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        segment_size: IggyByteSize::from(SEGMENT_BYTES as u64),
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut sim, client) = file_cluster(0x5EED_0236, CLUSTER_REPLICAS, namespace, true, config);
    tests::join_disconnect_group(&mut sim, &client);
    sim.discover_partition_contexts(&client);
    let producer = BatchProducer::new(21_000, 0, 0).unwrap();
    let mut replies = DefaultHasher::new();
    let mut expected = Vec::new();
    for payload in [
        Bytes::from(vec![b'a'; SEGMENT_BYTES / 2]),
        Bytes::from(vec![b'b'; SEGMENT_BYTES / 2]),
        Bytes::from_static(b"active-tail"),
    ] {
        let retry = expected.is_empty().then_some(producer);
        expected.push(send_one(&mut sim, &client, namespace, payload, retry));
    }
    for (kind, offset) in OFFSETS {
        let request = client.store_consumer_offset(namespace, kind, 0, offset, AckLevel::Quorum);
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, request);
        assert_eq!(reply.header().status, 0, "offset kind {kind} must commit");
        (kind, offset, reply.header().op, reply.header().commit).hash(&mut replies);
    }
    let target = restart_and_accept_target(&mut sim, namespace, expected[0].op);
    let mut head = target;
    PARTITION_REPAIRS.set(0);
    for peer in 0..LAGGING {
        hook_link(&mut sim, peer, LAGGING, count_partition_repairs);
    }
    if let Some(payload) = suffix {
        expected.push(send_during_fetch(&mut sim, &client, namespace, payload));
        head = group_state(&sim, 0, namespace).2;
        assert!(head > target);
    }
    assert!(
        step_until_committed(&mut sim, LAGGING, namespace, head, SETUP_TOTAL_STEPS),
        "receiver stopped at {:?}, target {target}, head {head}, sessions {:?}",
        group_state(&sim, LAGGING, namespace),
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.accepted_target, Some(target));
    assert!(installed.spills > 0, "{installed:?}");
    assert_eq!(
        PARTITION_REPAIRS.get() > 0,
        head > target,
        "only a suffix above the installed target should need journal repair"
    );
    let ranges = &installed.requested_ranges;
    assert!(
        ranges
            .iter()
            .zip(ranges.iter().skip(1))
            .any(|(first, second)| {
                first.artifact == second.artifact
                    && first.offset == 0
                    && second.offset == u64::from(first.len)
            }),
        "no multi-chunk artifact, got {installed:?}"
    );
    assert_receiver_history(&mut sim, namespace, &expected);
    reboot_and_lead(&mut sim, &client, namespace, head, producer, &mut expected);
    expected.hash(&mut replies);
    (
        sim.schedule_hash(),
        replies.finish(),
        sim.transfer_history.partition(namespace, LAGGING),
    )
}

fn assert_receiver_history(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    expected: &[Acknowledged],
) {
    let copy = partition_copy(sim, LAGGING, namespace);
    assert!(!copy.requires_state_transfer());
    assert_eq!(
        copy.get_consumer_offset(PollingConsumer::Consumer(0, 0)),
        Some(OFFSETS[0].1)
    );
    assert_eq!(
        copy.get_consumer_offset(PollingConsumer::ConsumerGroup(0, 0)),
        Some(OFFSETS[1].1)
    );
    assert_eq!(copy.external_group_offset(0), Some(OFFSETS[2].1));
    assert_receiver_messages(sim, namespace, expected);
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts {
            nonempty_completions: 1,
            ..TransferCounts::default()
        },
        "the first transfer must suffice across the receiver's restart"
    );
}

fn reboot_and_lead(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    head: u64,
    producer: BatchProducer,
    expected: &mut Vec<Acknowledged>,
) {
    sim.network.heal();
    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.offsets(usize::from(LAGGING), namespace).is_some()
        }),
        "the restarted receiver never reopened its partition"
    );
    assert!(
        !partition_copy(sim, LAGGING, namespace).requires_state_transfer(),
        "an intact install must recover from the local files"
    );
    wait_for_primary(sim, namespace, 0, head);
    assert_receiver_history(sim, namespace, expected);
    // A node declines new primaries while its quorum credit is out, and the
    // coordinator grants a move only to a target that its probe found ready.
    if !partition_fresh(sim, LAGGING) {
        assert!(
            step_until_true(sim, SETUP_TOTAL_STEPS, |sim| partition_fresh(sim, LAGGING)),
            "the restarted receiver never regained its quorum credit"
        );
    }
    grant_primary(sim, namespace, LAGGING);
    wait_for_primary(sim, namespace, LAGGING, head);

    sim.shell_login_via(client, LAGGING);
    // Login forwards to the metadata primary. The partition cannot admit a
    // request carrying that metadata revision until the login applies here.
    let login = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .applied_frontier()
        .get();
    assert!(step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[usize::from(LAGGING)].shards[0]
            .plane
            .metadata()
            .applied_frontier()
            .get()
            >= login
    }));
    let before = sim.offsets(usize::from(LAGGING), namespace).unwrap();
    let original = &expected[0];
    let request =
        client.send_producer_messages(namespace, producer, std::slice::from_ref(&original.payload));
    let retry = (0..DRAIN_STEPS)
        .find_map(|_| {
            let reply = tests::submit_and_wait_for_reply(sim, CLIENT_ID, LAGGING, request.clone());
            (reply.header().status != IggyError::TransientNotAccepted.as_code()).then_some(reply)
        })
        .expect("the rebuilt primary never admitted the producer retry");
    assert_eq!(retry.header().status, 0, "producer retry failed");
    assert_eq!(
        retry.body(),
        original.receipt,
        "the new primary lost the producer's first receipt"
    );
    assert_eq!(
        sim.offsets(usize::from(LAGGING), namespace),
        Some(before),
        "a retry appended another batch"
    );

    let next = send_one(
        sim,
        client,
        namespace,
        Bytes::from_static(b"after-reboot"),
        None,
    );
    assert_eq!(next.offset, before.write_offset + 1);
    assert!(step_until_committed(
        sim,
        0,
        namespace,
        next.op,
        SETUP_TOTAL_STEPS
    ));
    expected.push(next);
    assert_receiver_history(sim, namespace, expected);
}

pub(super) fn wait_for_primary(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    leader: u8,
    head: u64,
) {
    let states = |sim: &Simulator| {
        (0..CLUSTER_REPLICAS)
            .map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
            .collect::<Vec<_>>()
    };
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            let view = partition_copy(sim, leader, namespace).consensus().view();
            (0..CLUSTER_REPLICAS).all(|replica| {
                let copy = partition_copy(sim, replica, namespace);
                let consensus = copy.consensus();
                consensus.status() == Status::Normal
                    && consensus.view() == view
                    && consensus.is_primary() == (replica == leader)
                    && consensus.commit_min() >= head
                    && !consensus.awaits_recovery_view()
                    && !consensus.view_log_unproven()
                    && !copy.view_fenced()
            })
        }),
        "expected primary {leader} at op {head}, got {:?}",
        states(sim)
    );
}

/// The source starts the drain only once fresh heartbeat answers confirm the
/// target and a view change quorum, as for a grant of a coordinator round.
pub(super) fn grant_primary(sim: &Simulator, namespace: IggyNamespace, target: u8) {
    const GRANT_TIMEOUT: Duration = Duration::from_secs(1);
    let source = sim
        .primary_index(namespace)
        .expect("a primary grants the handoff");
    let shard = sim.replicas[usize::from(source)].partition_shard(namespace);
    let copy = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let grant = PreparedPrimaryTransfer {
        origin: PrimaryTransferOrigin::Coordinator,
        created_revision: copy.created_revision(),
        configuration_epoch: copy.consensus().configuration_epoch(),
        expected_view: copy.consensus().view(),
        target,
        expires_at: shard.bus.monotonic_now() + GRANT_TIMEOUT,
    };
    assert!(
        shard.receive_primary_transfer_grant(namespace, grant),
        "source {source} rejected the handoff to {target}"
    );
}

fn restart_and_accept_target(sim: &mut Simulator, namespace: IggyNamespace, first_op: u64) -> u64 {
    let target = group_state(sim, 0, namespace).2;
    assert!(step_until_committed(
        sim,
        1,
        namespace,
        target,
        SETUP_TOTAL_STEPS
    ));
    for peer in 0..LAGGING {
        let copy = partition_copy(sim, peer, namespace);
        let segments = copy.log.segments();
        assert!(
            segments[0].sealed
                && !copy.log.active_segment().sealed
                && copy.log.active_segment().size.as_bytes_u64() > 0,
            "{segments:?}"
        );
        assert!(
            copy.log
                .journal()
                .inner
                .repair_retained_from()
                .is_some_and(|floor| first_op < floor),
            "peer {peer} can still repair the first send at op {first_op}"
        );
    }
    lose_copy_with_transfers_blocked(sim, namespace);
    assert_history_fenced(sim, namespace);
    assert!(
        !sim.transfer_history
            .partition(namespace, LAGGING)
            .is_empty(),
        "the loss never armed a transfer"
    );
    sim.network.heal();
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.transfer_history
                .partition(namespace, LAGGING)
                .iter()
                .any(|session| session.accepted_target == Some(target))
        }),
        "no target at {target}, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    target
}

fn send_during_fetch(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    payload: &'static [u8],
) -> Acknowledged {
    // Keep the first chunk in flight until the healthy pair has committed the suffix.
    const CHUNK_DELAY: u64 = 40;
    let chunks = sim.network.command_counts()[Command::StateChunk as usize];
    for peer in 0..LAGGING {
        sim.network
            .link_filter_mut(ProcessId::Replica(peer), ProcessId::Replica(LAGGING))
            .remove(Command::Prepare);
        *sim.network
            .link_extra_delay(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = CHUNK_DELAY;
    }
    let sent = send_one(sim, client, namespace, Bytes::from_static(payload), None);
    assert_eq!(
        sim.network.command_counts()[Command::StateChunk as usize],
        chunks,
        "the first chunk should still be in flight"
    );
    for peer in 0..LAGGING {
        *sim.network
            .link_extra_delay(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = 0;
    }
    sent
}

const STAGING_BYTES: u64 = 4 * 1024 * 1024;

fn blocked_pull() -> (Simulator, IggyNamespace, Acknowledged) {
    let (sim, namespace, sent, _) = blocked_pull_with_client(false);
    (sim, namespace, sent)
}

/// `ordered` keeps the send order on every link from the start, as TCP does.
fn blocked_pull_with_client(ordered: bool) -> (Simulator, IggyNamespace, Acknowledged, SimClient) {
    // The first log needs two chunks, leaving a network boundary inside the file.
    const LOG_BYTES: usize = 320 * 1024;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut network = cluster_network(0x5EED_0240, CLUSTER_REPLICAS);
    network.ordered = ordered;
    let (mut sim, client) = file_cluster_on(
        network,
        namespace,
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            transfer_slots: Some(1),
            transfer_space: IggyByteSize::from(STAGING_BYTES),
            ..FileBackedConfig::default()
        },
    );
    let sent = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'x'; LOG_BYTES]),
        None,
    );
    assert!(step_until_committed(
        &mut sim,
        1,
        namespace,
        sent.op,
        SETUP_TOTAL_STEPS
    ));
    lose_copy_with_transfers_blocked(&mut sim, namespace);
    assert_history_fenced(&mut sim, namespace);
    (sim, namespace, sent, client)
}

fn start_pull() -> (Simulator, IggyNamespace, Acknowledged, TransferRecord) {
    let (sim, namespace, sent, accepted, _) = start_pull_with_client(false);
    (sim, namespace, sent, accepted)
}

/// `ordered` as in [`blocked_pull_with_client`].
fn start_pull_with_client(
    ordered: bool,
) -> (
    Simulator,
    IggyNamespace,
    Acknowledged,
    TransferRecord,
    SimClient,
) {
    let (mut sim, namespace, sent, client) = blocked_pull_with_client(ordered);
    sim.network.heal();
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .transfer()
                .is_some_and(|session| session.target_accepted && session.scan.is_none())
        }),
        "no target, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let accepted = sim
        .transfer_history
        .partition(namespace, LAGGING)
        .pop()
        .unwrap();
    assert_eq!(accepted.accepted_target, Some(sent.op));
    let receiver = sim.replicas[usize::from(LAGGING)]
        .partition_shard(namespace)
        .plane
        .partitions();
    assert_eq!(receiver.transfers_inflight(), 1);
    let reserve = receiver.transfer_space().unwrap();
    assert!(
        reserve.free_bytes() < reserve.reserve_bytes() + STAGING_BYTES,
        "no staging space reserved"
    );
    (sim, namespace, sent, accepted, client)
}

fn assert_replacement_install(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    sent: Acknowledged,
    old: &TransferRecord,
) -> TransferRecord {
    let installed = wait_for_install(sim, namespace);
    assert_ne!(
        installed.session, old.session,
        "an obsolete session installed"
    );
    assert_eq!(installed.accepted_target, Some(sent.op));
    let receiver = sim.replicas[usize::from(LAGGING)]
        .partition_shard(namespace)
        .plane
        .partitions();
    assert_eq!(receiver.transfers_inflight(), 0, "a receiver slot leaked");
    let reserve = receiver.transfer_space().unwrap();
    assert_eq!(
        reserve.free_bytes(),
        reserve.reserve_bytes() + STAGING_BYTES,
        "staging bytes still held after install"
    );
    assert_receiver_messages(sim, namespace, &[sent]);
    installed
}

#[derive(Clone, Copy, Debug)]
enum TransferFrame {
    Request,
    Offer,
    LogSuffix,
    Offsets,
}

impl TransferFrame {
    fn matches(self, packet: &Packet) -> bool {
        let bytes = packet.message.as_slice();
        match (self, packet.message.header().command) {
            (Self::Request, Command::RequestStateTransfer) => {
                let header: &RequestStateTransferHeader = bytemuck::checked::from_bytes(
                    &bytes[..size_of::<RequestStateTransferHeader>()],
                );
                header.group != METADATA_GROUP
            }
            (Self::Offer, Command::StateTransferTarget) => {
                let header: &StateTransferTargetHeader =
                    bytemuck::checked::from_bytes(&bytes[..size_of::<StateTransferTargetHeader>()]);
                header.group != METADATA_GROUP && header.available == 1
            }
            (Self::LogSuffix | Self::Offsets, Command::StateChunk) => {
                let header: &StateChunkHeader =
                    bytemuck::checked::from_bytes(&bytes[..size_of::<StateChunkHeader>()]);
                // This copy has one two-chunk log followed by the offsets table.
                header.group != METADATA_GROUP
                    && matches!(
                        (self, header.artifact, header.offset),
                        (Self::LogSuffix, 0, 1..) | (Self::Offsets, 1, 0)
                    )
            }
            _ => false,
        }
    }
}

#[test]
fn given_one_lost_or_duplicated_transfer_frame_when_the_link_heals_should_install_exactly_once() {
    thread_local! {
        static NEXT: Cell<Option<TransferFrame>> = const { Cell::new(None) };
        static HELD: RefCell<Option<Packet>> = const { RefCell::new(None) };
    }
    fn intercept(packet: &Packet) -> bool {
        if NEXT.get().is_none_or(|frame| !frame.matches(packet)) {
            return false;
        }
        NEXT.set(None);
        HELD.set(Some(packet.clone()));
        true
    }

    for frame in [
        TransferFrame::Request,
        TransferFrame::Offer,
        TransferFrame::LogSuffix,
        TransferFrame::Offsets,
    ] {
        for duplicate in [false, true] {
            let (mut sim, namespace, sent) = blocked_pull();
            sim.network.heal();
            NEXT.set(Some(frame));
            hook_link(&mut sim, LAGGING, 0, intercept);
            hook_link(&mut sim, 0, LAGGING, intercept);
            assert!(
                step_until_true(&mut sim, SETUP_TOTAL_STEPS, |_| {
                    HELD.with_borrow(Option::is_some)
                }),
                "no {frame:?} crossed the donor link"
            );
            let held = HELD.take().unwrap();
            assert!(partition_copy(&sim, LAGGING, namespace).requires_state_transfer());
            if duplicate {
                sim.network
                    .submit_link(held.from, held.to, held.message.deep_copy(), held.link);
                sim.network
                    .submit_link(held.from, held.to, held.message, held.link);
            }
            let installed = wait_for_install(&mut sim, namespace);
            assert_eq!(
                installed.applied_op,
                Some(sent.op),
                "{frame:?}, duplicate={duplicate}"
            );
            assert_receiver_messages(&mut sim, namespace, &[sent]);
        }
    }
}

#[test]
fn given_a_lost_chunk_when_the_session_rearms_should_ignore_the_old_reply_at_the_same_cursor() {
    thread_local! {
        static LATE_CHUNK: RefCell<Option<Message<GenericHeader>>> = const { RefCell::new(None) };
    }

    fn hold_suffix(packet: &Packet) -> bool {
        if packet.message.header().command != Command::StateChunk {
            return false;
        }
        let header: &StateChunkHeader = bytemuck::checked::from_bytes(
            &packet.message.as_slice()[..size_of::<StateChunkHeader>()],
        );
        if header.group == METADATA_GROUP || header.offset == 0 {
            return false;
        }
        LATE_CHUNK.with_borrow_mut(|chunk| {
            chunk.get_or_insert_with(|| packet.message.deep_copy());
        });
        true
    }

    let (mut sim, namespace, sent, old) = start_pull();
    for peer in 0..LAGGING {
        hook_link(&mut sim, peer, LAGGING, hold_suffix);
    }
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |_| {
            LATE_CHUNK.with_borrow(Option::is_some)
        }),
        "the suffix never crossed the donor link"
    );
    let header: StateChunkHeader = LATE_CHUNK.with_borrow(|held| {
        let bytes = held.as_ref().unwrap().as_slice();
        *bytemuck::checked::from_bytes(&bytes[..size_of::<StateChunkHeader>()])
    });
    assert_eq!(header.nonce, old.session);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .transfer()
                .is_some_and(|session| {
                    session.nonce != old.session
                        && session.peer == header.replica
                        && session.target_accepted
                        && session
                            .artifacts
                            .get(header.artifact as usize)
                            .is_some_and(|artifact| artifact.received_len() == header.offset)
                })
        }),
        "no replacement session reached artifact {} at byte {}, sessions {:?}",
        header.artifact,
        header.offset,
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let session = partition_copy(&sim, LAGGING, namespace).transfer().unwrap();
    let (replacement, pulled) = (session.nonce, session.pulled_len);
    let stale = LATE_CHUNK.with_borrow_mut(Option::take).unwrap();
    let receiver = Rc::clone(sim.replicas[usize::from(LAGGING)].partition_shard(namespace));
    tests::complete_now(&mut sim, async move {
        receiver
            .on_message(MessageBag::try_from(stale).unwrap())
            .await;
    });
    let current = partition_copy(&sim, LAGGING, namespace).transfer().unwrap();
    assert_eq!((current.nonce, current.pulled_len), (replacement, pulled));
    for peer in 0..LAGGING {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = None;
    }
    let installed = assert_replacement_install(&mut sim, namespace, sent, &old);
    assert_eq!(installed.session, replacement);
}

#[test]
fn given_a_crashed_donor_when_it_reopens_should_resume_with_a_new_session() {
    let (mut sim, namespace, sent, old) = start_pull();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, LAGGING, namespace)
            .transfer()
            .is_some_and(|session| session.nonce == old.session && session.pulled_len > 0)
    }));
    sim.replica_crash(old.donor);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            let receiver = partition_copy(sim, LAGGING, namespace);
            receiver.transfer_attempts() > 0
                && receiver
                    .transfer()
                    .is_some_and(|session| session.nonce == old.session)
        }),
        "the receiver never retried the interrupted pull"
    );
    sim.replica_restart(old.donor);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| sim
        .offsets(usize::from(old.donor), namespace)
        .is_some()));
    assert!(!partition_copy(&sim, old.donor, namespace).requires_state_transfer());
    let installed = assert_replacement_install(&mut sim, namespace, sent, &old);
    assert_ne!(installed.donor, old.donor);
    assert!(installed.view > old.view);
    wait_for_primary(
        &mut sim,
        namespace,
        installed.donor,
        installed.applied_op.unwrap(),
    );
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, old.donor),
        TransferCounts::default()
    );
}

#[test]
fn given_a_spill_waiting_for_sync_when_the_view_changes_should_drop_the_stale_completion() {
    const NEW_PRIMARY: u8 = 1;
    let (mut sim, namespace, sent, old) = start_pull();
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeCompletion);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.storage_faults(LAGGING).is_paused()
    }));
    let active = partition_copy(&sim, LAGGING, namespace).transfer().unwrap();
    assert!(
        active.nonce == old.session && active.spill.is_some(),
        "the hold missed the spill"
    );
    grant_primary(&sim, namespace, NEW_PRIMARY);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(NEW_PRIMARY), namespace)
                .is_some_and(|state| {
                    state.is_primary && state.status == Status::Normal && state.view > old.view
                })
                && partition_copy(sim, LAGGING, namespace).consensus().view() > old.view
        }),
        "the new primary never took over the interrupted pull"
    );
    // A view change alone leaves a pinned snapshot valid. Restart the old
    // donor so the receiver's keepalive discovers the missing offer.
    sim.replica_crash(old.donor);
    sim.replica_restart(old.donor);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .transfer()
                .is_none_or(|session| session.nonce != old.session)
        }),
        "the old pull remained live after its offer expired"
    );
    assert!(sim.storage_faults(LAGGING).is_paused());
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts::default()
    );
    sim.storage_faults(LAGGING).resume();
    let installed = assert_replacement_install(&mut sim, namespace, sent, &old);
    assert!(installed.view > old.view);
    assert_eq!(installed.donor, NEW_PRIMARY);
}

#[test]
fn given_a_complete_pull_when_a_slow_superblock_write_holds_the_install_should_keep_the_session() {
    const NEW_PRIMARY: u8 = 1;
    // Past the stall budget of a session, one retry interval for each of
    // its retries and one more.
    const SLOW_WRITE_TICKS: u32 =
        (consensus::STATE_TRANSFER_MAX_STALL_RETRIES + 3) * partitions::REPAIR_RETRY_TICKS;
    // Keeps the chunks in flight until the receiver records the new view.
    const CHUNK_DELAY: u64 = 40;
    let (mut sim, namespace, sent, old, _) = start_pull_with_client(true);
    *sim.network
        .link_extra_delay(ProcessId::Replica(old.donor), ProcessId::Replica(LAGGING)) = CHUNK_DELAY;
    set_superblock_write_delay(&sim, namespace, CONSENSUS_TICK_INTERVAL * SLOW_WRITE_TICKS);
    grant_primary(&sim, namespace, NEW_PRIMARY);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            let receiver = partition_copy(sim, LAGGING, namespace);
            receiver.consensus().view() > old.view && receiver.view_persist_pending()
        }),
        "the receiver never began to record the new view"
    );
    // Only the write that records the new view is slow.
    set_superblock_write_delay(&sim, namespace, Duration::ZERO);
    *sim.network
        .link_extra_delay(ProcessId::Replica(old.donor), ProcessId::Replica(LAGGING)) = 0;
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .transfer()
                .is_some_and(|session| session.artifacts.iter().all(ChunkProgress::complete))
        }),
        "the pull never completed, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let receiver = partition_copy(&sim, LAGGING, namespace);
    assert!(
        receiver.view_persist_pending(),
        "the pull completed after the write"
    );
    assert_eq!(receiver.transfer().unwrap().nonce, old.session);

    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.transfer_history
                .partition_counts(namespace, LAGGING)
                .nonempty_completions
                > 0
        }),
        "no install, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let sessions = sim.transfer_history.partition(namespace, LAGGING);
    assert_eq!(
        sessions
            .iter()
            .find(|session| session.install == Some(InstallResult::Installed))
            .map(|session| session.session),
        Some(old.session),
        "the receiver threw away its complete pull, sessions {sessions:?}"
    );
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts {
            nonempty_completions: 1,
            ..TransferCounts::default()
        }
    );
    assert_receiver_messages(&mut sim, namespace, &[sent]);
}

fn set_superblock_write_delay(sim: &Simulator, namespace: IggyNamespace, delay: Duration) {
    sim.replicas[usize::from(LAGGING)]
        .partition_superblocks
        .borrow()
        .get(&namespace)
        .expect("the receiver holds a superblock of the partition")
        .1
        .set_write_delay(sim.executor.timer(), delay);
}

#[test]
fn given_an_accepted_offer_when_its_donor_renews_it_behind_the_new_primary_should_keep_the_pull() {
    const NEW_PRIMARY: u8 = 1;
    // The prepares and commits of the new primary reach the old one this many
    // ticks late, past the commit heartbeat, so the receiver hears of each
    // commit first.
    const LINK_DELAY: u64 = 60;
    const SENDS: usize = 6;
    let (mut sim, namespace, sent, old, client) = start_pull_with_client(true);
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeCompletion);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.storage_faults(LAGGING).is_paused()
    }));
    let active = partition_copy(&sim, LAGGING, namespace).transfer().unwrap();
    assert!(
        active.nonce == old.session && active.spill.is_some(),
        "the hold missed the spill"
    );
    grant_primary(&sim, namespace, NEW_PRIMARY);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(NEW_PRIMARY), namespace)
                .is_some_and(|state| {
                    state.is_primary && state.status == Status::Normal && state.view > old.view
                })
        }),
        "the new primary never took over"
    );
    *sim.network.link_extra_delay(
        ProcessId::Replica(NEW_PRIMARY),
        ProcessId::Replica(old.donor),
    ) = LINK_DELAY;
    let mut expected = vec![sent];
    for _ in 0..SENDS {
        expected.push(send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from_static(b"during-the-pull"),
            None,
        ));
        let session = partition_copy(&sim, LAGGING, namespace).transfer();
        assert_eq!(
            session.map(|session| session.nonce),
            Some(old.session),
            "the receiver dropped its accepted pull, sessions {:?}",
            sim.transfer_history.partition(namespace, LAGGING)
        );
    }
    assert!(sim.storage_faults(LAGGING).is_paused());
    sim.storage_faults(LAGGING).resume();
    *sim.network.link_extra_delay(
        ProcessId::Replica(NEW_PRIMARY),
        ProcessId::Replica(old.donor),
    ) = 0;
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.session, old.session);
    assert_eq!(
        sim.transfer_history.partition(namespace, LAGGING).len(),
        1,
        "the receiver opened another session"
    );
    let head = expected.last().unwrap().op;
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        namespace,
        head,
        SETUP_TOTAL_STEPS
    ));
    assert_receiver_messages(&mut sim, namespace, &expected);
}

#[test]
fn given_a_held_spill_when_the_donor_removes_its_oldest_segment_should_not_pull_another_offer() {
    let mut pull = held_spill_of_two_segments(CLUSTER_REPLICAS);
    let (sim, namespace, donor) = (&mut pull.sim, pull.namespace, pull.donor);
    let segments = partition_copy(sim, donor, namespace).log.segments().len();
    assert!(segments > 1, "the donor holds no sealed segment to remove");
    assert!(
        sim.replicas[usize::from(donor)]
            .partition_shard(namespace)
            .request_clean_partition(
                namespace,
                IggyTimestamp::from(0),
                IggyExpiry::NeverExpire,
                Some(0)
            )
    );
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, donor, namespace).log.segments().len() < segments
        }),
        "the donor kept its oldest segment"
    );
    renew_and_resume(sim);
    let installed = wait_for_install(sim, namespace);
    assert_eq!(
        (installed.session, installed.donor),
        (pull.nonce, donor),
        "the receiver lost the pull it accepted, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    assert_receiver_messages(sim, namespace, &pull.expected);
}

#[test]
fn given_a_held_spill_when_the_donor_restarts_and_leads_again_should_restart_the_pull_without_a_charge()
 {
    restart_donor_during_a_held_spill(Duration::ZERO);
}

/// The receiver records the view that the restarted donor leads with a slow
/// superblock write, and the swapped offer arrives while that write holds the
/// receiver's history. A pull that waited for the write would ask for its
/// next chunk meanwhile and get it from the swapped offer.
#[test]
fn given_a_held_spill_when_the_donor_swaps_the_offer_during_a_slow_view_write_should_restart_the_pull_without_a_charge()
 {
    const SLOW_WRITE_TICKS: u32 = 4 * partitions::REPAIR_RETRY_TICKS;
    restart_donor_during_a_held_spill(CONSENSUS_TICK_INTERVAL * SLOW_WRITE_TICKS);
}

/// The donor restarts while the receiver syncs the first segment of its
/// pull, leads again and answers the renewal with a new offer under the same
/// nonce. `view_write_delay` holds the receiver's write of that view.
fn restart_donor_during_a_held_spill(view_write_delay: Duration) {
    // Five, so the others keep a quorum while the donor recovers.
    const REPLICAS: u8 = 5;
    const OTHER: u8 = 1;
    let mut pull = held_spill_of_two_segments(REPLICAS);
    let (sim, namespace, donor) = (&mut pull.sim, pull.namespace, pull.donor);
    // The receiver's renewals reach the restarted donor once it leads again.
    let renewals = Command::RequestStateTransfer | Command::RequestStateChunk;
    *sim.network
        .link_filter_mut(ProcessId::Replica(LAGGING), ProcessId::Replica(donor)) -= renewals;
    sim.replica_crash(donor);
    sim.replica_restart(donor);
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(OTHER), namespace)
                .is_some_and(|state| state.is_primary && state.status == Status::Normal)
                && partition_fresh(sim, donor)
        }),
        "the restarted donor never rejoined behind a new primary"
    );
    // The tail and the offsets table that the donor offers next outgrow the
    // accepted ones.
    pull.expected.push(send_one(
        sim,
        &pull.client,
        namespace,
        Bytes::from_static(b"later"),
        None,
    ));
    for consumer in 1..=64 {
        let request = pull.client.store_consumer_offset(
            namespace,
            KIND_CONSUMER,
            consumer,
            1,
            AckLevel::Quorum,
        );
        let reply = tests::submit_and_wait_for_reply(sim, CLIENT_ID, OTHER, request);
        assert_eq!(reply.header().status, 0, "the offset store must commit");
    }
    set_superblock_write_delay(sim, namespace, view_write_delay);
    grant_primary(sim, namespace, donor);
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(usize::from(donor), namespace)
                .is_some_and(|state| state.is_primary && state.status == Status::Normal)
                && (view_write_delay.is_zero()
                    || partition_copy(sim, LAGGING, namespace).view_persist_pending())
        }),
        "the restarted donor never led again"
    );
    set_superblock_write_delay(sim, namespace, Duration::ZERO);
    *sim.network
        .link_filter_mut(ProcessId::Replica(LAGGING), ProcessId::Replica(donor)) |= renewals;
    renew_and_resume(sim);
    let installed = wait_for_install(sim, namespace);
    let sessions = sim.transfer_history.partition(namespace, LAGGING);
    assert_ne!(installed.session, pull.nonce, "the accepted offer is gone");
    // A charged failure moves the next session to another peer.
    assert!(
        sessions.iter().all(|session| session.donor == donor),
        "the receiver charged the donor for an offer it never accepted, sessions {sessions:?}"
    );
    assert_receiver_messages(sim, namespace, &pull.expected);
}

/// The receiver of a pull with two segments syncs the first one, which
/// waits until [`renew_and_resume`].
struct HeldSpill {
    sim: Simulator,
    client: SimClient,
    namespace: IggyNamespace,
    expected: Vec<Acknowledged>,
    nonce: u128,
    donor: u8,
}

fn held_spill_of_two_segments(replicas: u8) -> HeldSpill {
    const SEGMENT_BYTES: usize = 320 * 1024;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut network = cluster_network(0x5EED_0241, replicas);
    network.ordered = true;
    let (mut sim, client) = file_cluster_on(
        network,
        namespace,
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            segment_size: IggyByteSize::from(SEGMENT_BYTES as u64),
            ..FileBackedConfig::default()
        },
    );
    let mut expected = Vec::new();
    for payload in [
        Bytes::from(vec![b'a'; SEGMENT_BYTES / 2]),
        Bytes::from(vec![b'b'; SEGMENT_BYTES / 2]),
        Bytes::from_static(b"active-tail"),
    ] {
        expected.push(send_one(&mut sim, &client, namespace, payload, None));
    }
    let head = expected.last().unwrap().op;
    assert!(step_until_committed(
        &mut sim,
        1,
        namespace,
        head,
        SETUP_TOTAL_STEPS
    ));
    lose_copy_with_transfers_blocked(&mut sim, namespace);
    assert_history_fenced(&mut sim, namespace);
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeCompletion);
    sim.network.heal();
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.storage_faults(LAGGING).is_paused()
        }),
        "the receiver never synced a segment, sessions {:?}",
        sim.transfer_history.partition(namespace, LAGGING)
    );
    let session = partition_copy(&sim, LAGGING, namespace).transfer().unwrap();
    assert!(
        session.target_accepted && session.spill.is_some(),
        "the hold missed the spill"
    );
    let (nonce, donor) = (session.nonce, session.peer);
    HeldSpill {
        sim,
        client,
        namespace,
        expected,
        nonce,
        donor,
    }
}

/// Steps past a retry interval, so the receiver renews its offer while the
/// segment syncs, then lets the sync land.
fn renew_and_resume(sim: &mut Simulator) {
    for _ in 0..2 * partitions::REPAIR_RETRY_TICKS {
        sim.step();
    }
    assert!(sim.storage_faults(LAGGING).is_paused());
    sim.storage_faults(LAGGING).resume();
}

/// The candidate of a view must get every op that a vote for that view marks
/// as present.
///
/// Replica 2 loses power and with it ops 4 to 7, consumer offsets that
/// replicas 0 and 1 then checkpoint. It returns fenced into view 0, takes op 8
/// above its gap and asks for a state transfer. Replicas 0 and 1 lose power
/// before op 8 is on their disks. Every vote of the next view is untrusted,
/// and replica 2 offers op 8 in its own. Ordered links, as TCP delivers, and
/// one tick is 10 ms.
#[test]
fn given_a_fenced_copy_that_offers_an_op_in_its_vote_when_the_candidate_repairs_should_send_it() {
    /// From the restart of replica 2 to the send that only it keeps: after it
    /// returns to view 0 and before its transfer request.
    const RESTART_TO_SEND_TICKS: usize = 104;
    const SETTLE_TICKS: usize = 2_500;
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = replicated_checkpointing_cluster(0x5EED_1632, namespace);
    for index in 0..3 {
        send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(format!("synced-{index}")),
            None,
        );
    }
    step_ticks(&mut sim, 20);
    for replica in &sim.replicas {
        replica.partition_storage.writeback();
    }
    for consumer in 0..4 {
        let request =
            client.store_consumer_offset(namespace, KIND_CONSUMER, consumer, 0, AckLevel::Quorum);
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, request);
        assert_eq!(
            reply.header().status,
            0,
            "consumer offset {consumer} must commit"
        );
    }
    step_ticks(&mut sim, 90);
    sim.replica_crash(LAGGING);
    step_ticks(&mut sim, 80);
    sim.replica_restart(LAGGING);
    step_ticks(&mut sim, RESTART_TO_SEND_TICKS);
    let acked = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"kept-by-one"),
        None,
    );
    assert!(
        sim.partition_journaled_header(usize::from(LAGGING), namespace, acked.op)
            .is_some(),
        "replica 2 never took op {} above its gap",
        acked.op
    );

    for holder in [0, 1] {
        sim.replica_crash(holder);
    }
    step_ticks(&mut sim, 20);
    sim.replica_restart(0);
    step_ticks(&mut sim, 60);
    sim.replica_restart(1);
    step_ticks(&mut sim, SETTLE_TICKS);
    let primary = (0..CLUSTER_REPLICAS).find(|&replica| {
        sim.partition_consensus_state(usize::from(replica), namespace)
            .is_some_and(|state| state.is_primary && state.status == Status::Normal)
    });
    let Some(primary) = primary else {
        panic!(
            "no replica leads the partition: {:?}",
            (0..CLUSTER_REPLICAS)
                .map(|replica| group_state(&sim, replica, namespace))
                .collect::<Vec<_>>()
        );
    };
    assert_eq!(
        payload_at(&mut sim, primary, namespace, acked.offset).as_deref(),
        Some(acked.payload.as_ref())
    );
    send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"after-the-view"),
        None,
    );
}

/// Three replicas on ordered links with one file-backed `replicated`
/// partition, one evicted ring entry and a checkpoint after one idle second.
fn replicated_checkpointing_cluster(seed: u64, namespace: IggyNamespace) -> (Simulator, SimClient) {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_secs(1));
    let mut options = cluster_network(seed, CLUSTER_REPLICAS);
    options.ordered = true;
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        options,
        false,
        config,
    );
    sim.set_partition_durability(namespace, iggy_common::Durability::Replicated);
    sim.init_partition(namespace);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..CLUSTER_REPLICAS)
                .all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica opened its partition"
    );
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);
    (sim, client)
}

/// The payload of the message at `offset` that `replica` serves.
fn payload_at(
    sim: &mut Simulator,
    replica: u8,
    namespace: IggyNamespace,
    offset: u64,
) -> Option<Bytes> {
    let args = PollingArgs::new(PollingStrategy::offset(offset), 1, false);
    let poll = sim.poll_messages(
        usize::from(replica),
        namespace,
        PollingConsumer::Consumer(0, 0),
        &args,
    );
    let fragments = tests::complete_now(sim, poll).expect("the replica serves the poll");
    let batch = decode_batch_slice(fragments.first()?.as_slice()).ok()?;
    batch
        .iter()
        .next()
        .map(|message| Bytes::copy_from_slice(message.payload))
}

fn step_ticks(sim: &mut Simulator, ticks: usize) {
    for _ in 0..ticks {
        sim.step();
    }
}
