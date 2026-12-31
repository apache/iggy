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
use crate::metadata_transfer::TransferTargetReply;
use iggy_binary_protocol::PrepareProgressHeader;

/// Frames the shard sent to peer nodes, as `(peer, frame)`.
type SentFrames = Rc<RefCell<Vec<(u8, Message<GenericHeader>)>>>;

/// A shard that hosts a 3-member metadata group as member `replica` in
/// `view`. Its bus records each frame for the peer nodes, and refuses each
/// frame for the peer in `refused`.
fn batch_owner(
    replica: u8,
    view: u32,
    refused: &Rc<Cell<Option<u8>>>,
) -> (IoTestShard, SentFrames) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent: SentFrames = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    let refused = Rc::clone(refused);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        if refused.get() == Some(peer) {
            return Err(SendError::ReplicaNotConnected(peer));
        }
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        captured.borrow_mut().push((peer, message));
        Ok(())
    }));
    for peer in (0..3).filter(|peer| *peer != replica) {
        crate::test_support::connect_replica_on(&bus, peer, 1);
    }
    let (mut owner, _sender) = test_owner(&bus, None);
    let mut consensus = VsrConsensus::new(
        1,
        replica,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(view);
    consensus.set_log_view(view);
    consensus.mark_superblock_durable(view, view);
    owner.plane.inner_mut().0.consensus = Some(consensus);
    (owner, sent)
}

fn metadata_consensus(owner: &IoTestShard) -> &VsrConsensus<Rc<IggyMessageBus>> {
    owner.plane.inner().0.consensus.as_ref().unwrap()
}

fn metadata_commit(view: u32, timestamp: u64, state: u8, replica: u8) -> CommitEntry {
    let mut entry = CommitEntry::new(
        METADATA_GROUP,
        0,
        view,
        0,
        timestamp,
        HeartbeatState::Busy,
        replica,
        0,
    );
    entry.heartbeat_state = state;
    entry
}

/// The entries of each batch of `command` in `sent`, as `(peer, entries)`.
fn sent_batches<E: bytemuck::Pod>(sent: &SentFrames, command: Command) -> Vec<(u8, Vec<E>)> {
    sent.borrow()
        .iter()
        .filter(|(_, message)| message.header().command == command)
        .map(|(peer, message)| {
            let size = message.header().size as usize;
            let body = &message.as_slice()[HEADER_SIZE..size];
            (*peer, iggy_binary_protocol::batch_entries(body).collect())
        })
        .collect()
}

#[compio::test]
async fn given_a_pending_partition_view_when_the_write_lands_should_reply_to_the_newest_heartbeat()
{
    let (owner, sent) = batch_owner(0, REPAIR_VIEW, &Rc::new(Cell::new(None)));
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let mut backup = repairing_replica(&owner.bus, namespace, (0, 3), REPAIR_PRIMARY, 0, 0);
    backup.set_repair(None);
    backup.set_superblock(
        Rc::new(HeldSuperblock {
            entered: RefCell::new(None),
            held: RefCell::new(None),
        }),
        None,
    );
    let incarnation = backup.consensus().partition_incarnation();
    partitions.insert(namespace, backup);
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    let probe = Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut PrepareProgressHeader| {
            header.command = Command::PrepareProgress;
            header.size = u32::try_from(HEADER_SIZE).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.partition_incarnation = incarnation;
            header.replica = REPAIR_PRIMARY;
            header.view = REPAIR_VIEW;
            header.nonce = 1;
            header.kind = PrepareProgressHeader::PROBE;
            header.seal();
        },
    );
    owner.on_prepare_progress(&probe).await;
    assert!(sent.borrow().is_empty());
    let captured = {
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        let partitions::PartitionIoStep::Ready(plan) =
            partition.resume_io(partitions.config()).await
        else {
            panic!("the probe must queue the view write");
        };
        partition
            .capture_io(plan, partitions.config())
            .unwrap()
            .unwrap()
    };
    for timestamp in [5, 7, 6] {
        let heartbeat = CommitEntry::new(
            namespace.inner(),
            incarnation,
            REPAIR_VIEW,
            0,
            timestamp,
            HeartbeatState::Busy,
            REPAIR_PRIMARY,
            0,
        );
        owner
            .on_commit(&encode_commit_batch(1, REPAIR_PRIMARY, &[heartbeat]).unwrap())
            .await;
    }
    owner.flush_reply_outbox().await;
    assert!(sent.borrow().is_empty());
    let result = captured.job.execute().await;
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .accept_io(captured.identity, result)
        .unwrap();
    captured.gate.unwrap().release();
    partitions
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .begin_storage_recovery();
    for _ in 0..8 {
        owner.service_partition_io().await;
    }
    owner.flush_reply_outbox().await;
    let replies = sent_batches::<CommitReplyEntry>(&sent, Command::CommitReply);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].0, REPAIR_PRIMARY);
    assert_eq!(replies[0].1.len(), 1);
    assert_eq!(replies[0].1[0].timestamp_monotonic, 7);
    assert!(replies[0].1[0].storage_recovering());
    owner.on_prepare_progress(&probe).await;
    assert!(sent.borrow().iter().any(|(peer, message)| {
        *peer == REPAIR_PRIMARY && message.header().command == Command::PrepareProgress
    }));
}

#[compio::test]
async fn given_a_slow_metadata_view_write_when_it_lands_should_reply_without_another_heartbeat() {
    let (mut owner, sent) = batch_owner(0, 0, &Rc::new(Cell::new(None)));
    let (entered, started) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let metadata = &mut owner.plane.inner_mut().0;
    metadata.superblock = Some(Rc::new(HeldSuperblock {
        entered: RefCell::new(Some(entered)),
        held: RefCell::new(Some(held)),
    }));
    let consensus = metadata.consensus.as_mut().unwrap();
    consensus.set_view(REPAIR_VIEW);
    consensus.set_log_view(REPAIR_VIEW);
    consensus.init();
    let heartbeat = |timestamp| {
        let entry = metadata_commit(
            REPAIR_VIEW,
            timestamp,
            HeartbeatState::Busy as u8,
            REPAIR_PRIMARY,
        );
        encode_commit_batch(1, REPAIR_PRIMARY, &[entry]).unwrap()
    };
    let first = heartbeat(5);
    let second = heartbeat(7);
    let mut handling = std::pin::pin!(owner.on_commit(&first));
    assert!(futures::poll!(&mut handling).is_pending());
    started.await.unwrap();
    let mut newer = std::pin::pin!(owner.on_commit(&second));
    assert!(futures::poll!(&mut newer).is_pending());
    assert!(owner.reply_outbox.is_empty());
    release.send(()).unwrap();
    futures::join!(handling, newer);
    owner.flush_reply_outbox().await;
    let replies = sent_batches::<CommitReplyEntry>(&sent, Command::CommitReply);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].1.len(), 1);
    assert_eq!(replies[0].1[0].timestamp_monotonic, 7);
}

#[compio::test]
async fn given_a_batch_with_an_unknown_heartbeat_state_when_received_should_reject_only_that_entry()
{
    const VIEW: u32 = 1;
    let (owner, sent) = batch_owner(0, VIEW, &Rc::new(Cell::new(None)));
    metadata_consensus(&owner).init();
    let entries = [
        metadata_commit(VIEW, 5, 9, 1),
        metadata_commit(VIEW, 6, HeartbeatState::Busy as u8, 1),
    ];

    owner
        .on_commit(&encode_commit_batch(1, 1, &entries).unwrap())
        .await;
    owner.flush_reply_outbox().await;

    let replies = sent_batches::<CommitReplyEntry>(&sent, Command::CommitReply);
    assert_eq!(replies.len(), 1, "one reply batch for the primary node");
    let (peer, replies) = &replies[0];
    assert_eq!(*peer, 1);
    assert_eq!(
        replies
            .iter()
            .map(|reply| reply.timestamp_monotonic)
            .collect::<Vec<_>>(),
        [6],
        "only the valid entry gets a reply"
    );
}

#[compio::test]
async fn given_a_stale_commit_when_received_should_not_restart_the_heartbeat_timeout() {
    const VIEW: u32 = 1;
    const TIMEOUT: u64 = 10;
    let busy = HeartbeatState::Busy as u8;
    let cases = [
        (
            "a member that is not the primary",
            metadata_commit(VIEW, 20, busy, 2),
            true,
        ),
        (
            "an older view",
            metadata_commit(VIEW - 1, 20, busy, 0),
            true,
        ),
        (
            "an older timestamp",
            metadata_commit(VIEW, 5, busy, 1),
            true,
        ),
        ("the primary", metadata_commit(VIEW, 20, busy, 1), false),
    ];
    for (source, late, should_fire) in cases {
        let (owner, _sent) = batch_owner(0, VIEW, &Rc::new(Cell::new(None)));
        let consensus = metadata_consensus(&owner);
        consensus.init();
        consensus.set_heartbeat_schedule(HeartbeatSchedule {
            busy_timeout_ticks: TIMEOUT,
            ..HeartbeatSchedule::default()
        });
        let first = metadata_commit(VIEW, 10, busy, 1);
        owner
            .on_commit(&encode_commit_batch(1, 1, &[first]).unwrap())
            .await;
        for _ in 0..TIMEOUT - 4 {
            advance_and_tick(consensus, PlaneKind::Metadata);
        }
        owner
            .on_commit(&encode_commit_batch(1, late.replica, &[late]).unwrap())
            .await;
        let fired = (0..4).any(|_| {
            advance_and_tick(consensus, PlaneKind::Metadata)
                .iter()
                .any(|action| matches!(action, VsrAction::SendStartViewChange { .. }))
        });
        assert_eq!(fired, should_fire, "Commit from {source}");
    }
}

#[compio::test]
async fn given_a_corrupt_or_revision_one_batch_when_routed_should_drop_the_whole_frame() {
    let (owner, _sent) = batch_owner(0, 1, &Rc::new(Cell::new(None)));
    let unparsable = || {
        owner
            .metrics
            .frame_drop_count(frame_drop_variant::CONSENSUS, frame_drop_reason::UNPARSABLE)
    };
    let commit = encode_commit_batch(
        1,
        1,
        &[metadata_commit(1, 1, HeartbeatState::Busy as u8, 1)],
    )
    .unwrap();
    let reply = crate::commit_batch::encode_commit_reply_batch(
        1,
        1,
        &[CommitReplyEntry::new(METADATA_GROUP, 0, 1, 1, 1, 0)],
    )
    .unwrap();
    let flip_body = |message: Message<GenericHeader>| {
        let mut bytes = message.as_slice().to_vec();
        bytes[HEADER_SIZE] ^= 1;
        Message::<GenericHeader>::try_from(Owned::copy_from_slice(&bytes)).unwrap()
    };
    let reply_count_mismatch = forge::<CommitReplyHeader>(reply.as_slice(), |header| {
        header.entry_count = 2;
    });
    // Revision 1 put the group of a lone Commit in the header and sent no
    // body. Its header-only frame cannot match any entry count.
    let revision_one_commit = forge::<CommitHeader>(&commit.as_slice()[..HEADER_SIZE], |header| {
        header.size = u32::try_from(HEADER_SIZE).unwrap();
    });
    let revision_one_reply =
        forge::<CommitReplyHeader>(&reply.as_slice()[..HEADER_SIZE], |header| {
            header.size = u32::try_from(HEADER_SIZE).unwrap();
        });
    let frames = [
        flip_body(commit.clone().into_generic()),
        flip_body(reply.clone().into_generic()),
        reply_count_mismatch,
        revision_one_commit,
        revision_one_reply,
    ];
    let dropped = frames.len() as u64;

    for frame in frames {
        owner.dispatch(frame);
    }

    assert_eq!(unparsable(), dropped);
    assert_eq!(owner.metrics.commit_batch_counts()[2], 0);
    assert_eq!(owner.metrics.commit_reply_batch_counts()[2], 0);
    owner.dispatch(commit.into_generic());
    owner.dispatch(reply.into_generic());
    assert_eq!(unparsable(), dropped, "valid frames pass");
    assert_eq!(owner.metrics.commit_batch_counts()[2], 1);
    assert_eq!(owner.metrics.commit_reply_batch_counts()[2], 1);
}

/// A copy of `bytes` with an edited and sealed header of type `H`. The
/// typed checks do not run, so the frame can break them.
fn forge<H>(bytes: &[u8], edit: impl FnOnce(&mut H)) -> Message<GenericHeader>
where
    H: ConsensusHeader + bytemuck::CheckedBitPattern + bytemuck::NoUninit,
{
    let mut bytes = bytes.to_vec();
    let header: &mut H = bytemuck::checked::from_bytes_mut(&mut bytes[..size_of::<H>()]);
    edit(header);
    header.seal();
    Message::<GenericHeader>::try_from(Owned::copy_from_slice(&bytes)).unwrap()
}

#[compio::test]
async fn given_manual_ticks_when_a_group_starts_should_send_heartbeats_on_the_grid_and_eager_commits_at_once()
 {
    const START_TICK: u64 = 3;
    let (owner, sent) = batch_owner(0, 0, &Rc::new(Cell::new(None)));
    let schedule = HeartbeatSchedule::default();
    let mut scratch = Vec::new();
    // The shard ticks that sent metadata Commit entries, and those entries.
    let mut commits_by_tick: Vec<(u64, Vec<CommitEntry>)> = Vec::new();
    let consensus = metadata_consensus(&owner);
    consensus.set_commit_message_ticks(schedule.busy_interval_ticks);
    for tick in 1..=START_TICK {
        shard_tick(&owner, &mut scratch).await;
        take_metadata_commits(&sent, tick, &mut commits_by_tick);
    }
    consensus.init();
    let first_grid = START_TICK.next_multiple_of(schedule.grid_ticks);
    let second = first_grid + schedule.busy_interval_ticks;
    for tick in START_TICK + 1..=second {
        shard_tick(&owner, &mut scratch).await;
        take_metadata_commits(&sent, tick, &mut commits_by_tick);
    }
    assert_eq!(
        commits_by_tick
            .iter()
            .map(|(tick, entries)| (*tick, entries[0].heartbeat_state()))
            .collect::<Vec<_>>(),
        [
            (first_grid, Ok(HeartbeatState::Busy)),
            (second, Ok(HeartbeatState::Busy)),
        ],
        "first heartbeat on the next grid tick, the next one period later"
    );

    let prepare = metadata_prepares(1, 0).remove(0);
    consensus.pipeline_message(PlaneKind::Metadata, &prepare);
    let _ = consensus.handle_prepare_ok(
        PlaneKind::Metadata,
        &PrepareOkHeader {
            command: Command::PrepareOk,
            replica: 1,
            view: 0,
            op: 1,
            prepare_checksum: prepare.header().checksum,
            ..Default::default()
        },
    );
    consensus.advance_commit_max(1);
    assert_eq!(consensus.pop_committed_prepare().unwrap().header.op, 1);
    consensus.advance_commit_min(1);
    consensus.request_eager_commit();
    commits_by_tick.clear();
    let eager_tick = second + 1;
    assert!(!schedule.is_grid_tick(eager_tick));
    shard_tick(&owner, &mut scratch).await;
    take_metadata_commits(&sent, eager_tick, &mut commits_by_tick);
    assert_eq!(
        commits_by_tick
            .iter()
            .map(|(tick, entries)| (*tick, entries[0].heartbeat_state(), entries[0].commit))
            .collect::<Vec<_>>(),
        [(eager_tick, Ok(HeartbeatState::Eager), 1)],
        "an eager Commit leaves in the batch of the same shard tick"
    );
}

async fn shard_tick(owner: &IoTestShard, scratch: &mut Vec<IggyNamespace>) {
    owner.tick_metadata().await;
    let _ = owner.tick_partitions(scratch).await;
}

/// Move the metadata Commit entries sent to node 1 out of `sent`, and
/// record them for shard tick `tick`.
fn take_metadata_commits(
    sent: &SentFrames,
    tick: u64,
    commits_by_tick: &mut Vec<(u64, Vec<CommitEntry>)>,
) {
    let entries: Vec<CommitEntry> = sent_batches::<CommitEntry>(sent, Command::Commit)
        .into_iter()
        .filter(|(peer, _)| *peer == 1)
        .flat_map(|(_, entries)| entries)
        .filter(|entry| entry.group == METADATA_GROUP)
        .collect();
    sent.borrow_mut().clear();
    if !entries.is_empty() {
        commits_by_tick.push((tick, entries));
    }
}

#[compio::test]
async fn given_a_refused_reply_batch_when_flushed_should_drop_it_and_reply_again_on_the_next_commit()
 {
    const VIEW: u32 = 1;
    let refused = Rc::new(Cell::new(Some(1)));
    let (owner, sent) = batch_owner(0, VIEW, &refused);
    metadata_consensus(&owner).init();
    let busy = HeartbeatState::Busy as u8;

    owner
        .on_commit(&encode_commit_batch(1, 1, &[metadata_commit(VIEW, 1, busy, 1)]).unwrap())
        .await;
    owner.flush_reply_outbox().await;
    assert!(
        owner.reply_outbox.is_empty(),
        "the refused batch is dropped"
    );
    assert_eq!(owner.metrics.commit_reply_batch_counts()[0], 0);

    refused.set(None);
    owner.flush_reply_outbox().await;
    assert!(
        sent.borrow().is_empty(),
        "the dropped batch is not sent again"
    );
    owner
        .on_commit(&encode_commit_batch(1, 1, &[metadata_commit(VIEW, 2, busy, 1)]).unwrap())
        .await;
    owner.flush_reply_outbox().await;
    let replies = sent_batches::<CommitReplyEntry>(&sent, Command::CommitReply);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].1.len(), 1);
    assert_eq!(
        replies[0].1[0].timestamp_monotonic, 2,
        "a new reply for the new Commit"
    );
}

#[compio::test]
async fn given_a_commit_replayed_between_ticks_when_the_shard_ticks_should_send_one_batch_per_peer()
{
    const START_TICK: u64 = 3;
    const REPLAYED_GROUP: u64 = 42;
    let (owner, sent) = batch_owner(0, 0, &Rc::new(Cell::new(None)));
    let schedule = HeartbeatSchedule::default();
    let mut scratch = Vec::new();
    let consensus = metadata_consensus(&owner);
    consensus.set_commit_message_ticks(schedule.busy_interval_ticks);
    for _ in 1..=START_TICK {
        shard_tick(&owner, &mut scratch).await;
    }
    consensus.init();
    let first_grid = START_TICK.next_multiple_of(schedule.grid_ticks);
    for _ in START_TICK + 1..first_grid {
        shard_tick(&owner, &mut scratch).await;
    }
    sent.borrow_mut().clear();

    // The pump replays a deferred Commit between two shard ticks.
    let replayed = CommitEntry::new(REPLAYED_GROUP, 0, 0, 0, 0, HeartbeatState::Busy, 0, 0);
    for peer in [1, 2] {
        owner.commit_outbox.push(
            consensus.cluster(),
            consensus.node_id(),
            peer,
            QueuedCommit {
                entry: replayed,
                member: peer,
            },
        );
    }
    shard_tick(&owner, &mut scratch).await;

    let batches = sent_batches::<CommitEntry>(&sent, Command::Commit);
    for peer in [1, 2] {
        let to_peer: Vec<&Vec<CommitEntry>> = batches
            .iter()
            .filter(|(to, _)| *to == peer)
            .map(|(_, entries)| entries)
            .collect();
        assert_eq!(to_peer.len(), 1, "one Commit batch for node {peer}");
        let groups: Vec<u64> = to_peer[0].iter().map(|entry| entry.group).collect();
        assert!(
            groups.contains(&REPLAYED_GROUP) && groups.contains(&METADATA_GROUP),
            "the batch for node {peer} holds the replayed entry and the heartbeat"
        );
    }
}

#[compio::test]
async fn given_a_bus_cap_of_two_commits_when_five_are_queued_for_one_peer_should_send_three_frames_in_order()
 {
    const PEER: u8 = 1;
    const QUEUED: u64 = 5;
    let cap = HEADER_SIZE + 2 * size_of::<CommitEntry>();
    let (owner, sent) = batch_owner(0, 0, &Rc::new(Cell::new(None)));
    owner.set_bus_max_message_size(cap);
    let consensus = metadata_consensus(&owner);
    let groups: Vec<u64> = (1..=QUEUED).collect();
    for &group in &groups {
        owner.commit_outbox.push(
            consensus.cluster(),
            consensus.node_id(),
            PEER,
            QueuedCommit {
                entry: CommitEntry::new(group, 0, 0, 0, 0, HeartbeatState::Busy, 0, 0),
                member: PEER,
            },
        );
    }

    owner.flush_commit_outbox().await;

    for (_, frame) in sent.borrow().iter() {
        assert!(
            frame.header().size as usize <= cap,
            "frame above the bus cap"
        );
    }
    let batches = sent_batches::<CommitEntry>(&sent, Command::Commit);
    assert!(batches.iter().all(|(peer, _)| *peer == PEER));
    assert_eq!(
        batches
            .iter()
            .map(|(_, entries)| entries.len())
            .collect::<Vec<_>>(),
        [2, 2, 1]
    );
    let sent_groups: Vec<u64> = batches
        .iter()
        .flat_map(|(_, entries)| entries.iter().map(|entry| entry.group))
        .collect();
    assert_eq!(sent_groups, groups);
}

#[compio::test]
async fn given_a_bus_cap_of_two_replies_when_five_are_queued_for_one_peer_should_send_three_frames_in_order()
 {
    const PEER: u8 = 1;
    const QUEUED: u64 = 5;
    let cap = HEADER_SIZE + 2 * size_of::<CommitReplyEntry>();
    let (owner, sent) = batch_owner(0, 0, &Rc::new(Cell::new(None)));
    owner.set_bus_max_message_size(cap);
    let consensus = metadata_consensus(&owner);
    let groups: Vec<u64> = (1..=QUEUED).collect();
    for &group in &groups {
        owner.reply_outbox.push(
            consensus.cluster(),
            consensus.node_id(),
            PEER,
            CommitReplyEntry::new(group, 0, 0, 0, 0, 0),
        );
    }

    owner.flush_reply_outbox().await;

    for (_, frame) in sent.borrow().iter() {
        assert!(
            frame.header().size as usize <= cap,
            "frame above the bus cap"
        );
    }
    let batches = sent_batches::<CommitReplyEntry>(&sent, Command::CommitReply);
    assert!(batches.iter().all(|(peer, _)| *peer == PEER));
    assert_eq!(
        batches
            .iter()
            .map(|(_, entries)| entries.len())
            .collect::<Vec<_>>(),
        [2, 2, 1]
    );
    let sent_groups: Vec<u64> = batches
        .iter()
        .flat_map(|(_, entries)| entries.iter().map(|entry| entry.group))
        .collect();
    assert_eq!(sent_groups, groups);
}

/// A receiver drops the link on a frame above its bus cap, so a descriptor
/// goes out only when it fits. One at the cap still goes out.
#[compio::test]
async fn given_a_transfer_descriptor_above_the_bus_cap_when_answering_a_request_should_send_the_refusal()
 {
    const REQUESTER: u8 = 1;
    const NONCE: u128 = 7;
    const VIEW: u32 = 3;
    const COMMIT_OP: u64 = 5;
    const COMMIT_MAX: u64 = 9;
    let (owner, sent) = batch_owner(0, VIEW, &Rc::new(Cell::new(None)));
    let consensus = metadata_consensus(&owner);
    let manifest = [
        StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, COMMIT_OP, b"snapshot"),
        StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, COMMIT_OP, b"table"),
    ];
    let refusal_size = size_of::<StateTransferTargetHeader>();
    let descriptor_size = refusal_size + consensus::encode_state_manifest(&manifest).len();

    for (cap, available, frame_size) in [
        (descriptor_size, 1, descriptor_size),
        (descriptor_size - 1, 0, refusal_size),
    ] {
        owner.set_bus_max_message_size(cap);
        sent.borrow_mut().clear();

        owner
            .send_state_transfer_target(
                TransferTargetReply {
                    cluster: consensus.cluster(),
                    self_id: consensus.replica(),
                    members: consensus.members(),
                    target: TransferPeer::Member(REQUESTER),
                    nonce: NONCE,
                    namespace: METADATA_GROUP,
                    partition_incarnation: consensus.partition_incarnation(),
                    configuration_epoch: consensus.configuration_epoch(),
                },
                crate::TransferDescriptor::available(&manifest, COMMIT_OP, VIEW, COMMIT_MAX),
            )
            .await;

        let replies: Vec<_> = sent
            .borrow()
            .iter()
            .map(|(peer, frame)| {
                let reply = Message::<StateTransferTargetHeader>::try_from(Owned::copy_from_slice(
                    frame.as_slice(),
                ))
                .unwrap();
                let header = reply.header();
                (
                    *peer,
                    header.nonce,
                    header.available,
                    header.unavailable_transient,
                    header.size as usize,
                    header.view,
                    header.commit_max,
                )
            })
            .collect();
        assert_eq!(
            replies,
            [(REQUESTER, NONCE, available, 0, frame_size, VIEW, COMMIT_MAX)],
            "bus cap {cap}: (peer, nonce, available, transient, frame size, view, commit max) \
             of each reply"
        );
    }
}

/// The read cache that a topic sets reaches each of its partitions: its
/// size shared between them, its readahead as it is, and zero as a value
/// that keeps nothing. What the topic leaves unset is the shard's.
#[test]
fn given_a_topic_that_sets_its_read_cache_when_its_partitions_read_should_share_the_size_between_them()
 {
    const MIB: u64 = 1 << 20;
    let bus = Rc::new(IggyMessageBus::new(0));
    let settings_of = |read_cache: iggy_common::TopicReadCache| {
        let (owner, _) = test_owner_shaped(&bus, None, (None, None), |topic| {
            topic.resolved.read_cache = read_cache;
        });
        let settings: Vec<_> = (0..TEST_PARTITIONS)
            .map(|partition_id| {
                owner.partition_read_settings(IggyNamespace::new(0, 0, partition_id))
            })
            .collect();
        assert!(
            settings.windows(2).all(|pair| pair[0] == pair[1]),
            "every partition of the topic reads alike"
        );
        assert_eq!(
            owner.partition_read_settings(IggyNamespace::new(0, 1, 0)),
            partitions::PartitionReadSettings::SHARD,
            "a topic that is gone leaves it to the shard"
        );
        settings[0].clone()
    };
    let bytes = |value: u64| Some(IggyByteSize::from(value));

    assert_eq!(
        settings_of(iggy_common::TopicReadCache::default()),
        partitions::PartitionReadSettings::SHARD
    );
    assert_eq!(
        settings_of(iggy_common::TopicReadCache {
            size: bytes(3 * 4 * MIB),
            read_ahead: bytes(MIB),
        }),
        partitions::PartitionReadSettings::new(Some(usize::try_from(4 * MIB).unwrap()), Some(MIB))
    );
    assert_eq!(
        settings_of(iggy_common::TopicReadCache {
            size: bytes(0),
            read_ahead: bytes(0),
        }),
        partitions::PartitionReadSettings::new(Some(0), Some(0))
    );
    assert_eq!(
        settings_of(iggy_common::TopicReadCache {
            size: None,
            read_ahead: bytes(MIB),
        }),
        partitions::PartitionReadSettings::new(None, Some(MIB)),
        "an unset size sets no limit, whatever the shard's cache is"
    );
}

/// Commit the shadow topic operation `request` at `op` on `owner`.
fn apply_shadow_topic<B: MessageBus + Clone + 'static>(
    owner: &IoTestShard<B>,
    op: u64,
    request: &ShadowTopicRequest,
) {
    let body = request.to_bytes();
    let size = size_of::<PrepareHeader>() + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
    let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::ShadowTopic;
        header.op = op;
        header.size = u32::try_from(size).unwrap();
    });
    let reply = owner.plane.metadata().mux_stm.update(prepare).unwrap();
    assert_eq!(reply.code, 0, "{request:?}");
}

/// A shadow topic reads with the read cache that its peer's topic sets:
/// what its adoption carries, and then what each change carries, from
/// the next poll on. A value that this node's cache cannot keep is
/// passed on as the peer set it, for the cache to bound.
#[test]
fn given_a_shadow_topic_when_its_peer_changes_the_read_cache_should_read_with_it_from_the_next_poll()
 {
    const MIB: u64 = 1 << 20;
    const PARTITIONS: u32 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _) = test_owner_shaped(&bus, None, (None, None), |_| {});
    let target = ShadowTopicTarget {
        stream_id: 1,
        source: ShadowStream {
            origin: "dc-b".to_owned(),
            cluster_uid: 0x0b0b,
            stream_id: 7,
        },
        topic_id: 3,
        created_revision: 41,
    };
    apply_shadow_topic(
        &owner,
        1,
        &ShadowTopicRequest::CreateStream {
            source: target.source.clone(),
            name: WireName::new("__shadow_dc-b_orders").unwrap(),
        },
    );
    let options = iggy_common::TopicCreateOptions {
        read_cache: iggy_common::TopicReadCache {
            size: Some(IggyByteSize::from(16 * MIB)),
            read_ahead: Some(IggyByteSize::from(MIB)),
        },
        ..iggy_common::TopicCreateOptions::default()
    };
    let create = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(target.stream_id),
            partitions_count: PARTITIONS,
            name: WireName::new("payments").unwrap(),
            options: options.to_wire().unwrap(),
        },
        derived_options: WireOptions::empty(),
        partitions: (0..PARTITIONS)
            .map(|partition_id| CreatedPartitionAssignment {
                partition_id,
                consensus_group_id: 100 + u64::from(partition_id),
                initial_view: 0,
                members: Vec::new(),
            })
            .collect(),
        initial_segments_count: 1,
    };
    apply_shadow_topic(
        &owner,
        2,
        &ShadowTopicRequest::AdoptTopic {
            target: target.clone(),
            create: Box::new(create),
            retention: ShadowRetention::default(),
            geo_mode: iggy_common::GeoMode::Geo,
            origin_tiers: false,
            published: false,
        },
    );
    let namespace = IggyNamespace::new(1, 3, 1);
    let mib = |count: u64| usize::try_from(count * MIB).unwrap();

    assert_eq!(
        owner.partition_read_settings(namespace),
        partitions::PartitionReadSettings::new(Some(mib(8)), Some(MIB)),
        "what the adoption carried"
    );

    let changes = [
        (Some(0), None, Some(0), None),
        (
            Some(512 * 1024),
            Some(4 * MIB),
            Some(256 * 1024),
            Some(4 * MIB),
        ),
        (None, None, None, None),
    ];
    for (op, (size, read_ahead, limit, partition_read_ahead)) in (3..).zip(changes) {
        apply_shadow_topic(
            &owner,
            op,
            &ShadowTopicRequest::SetReadCache {
                target: target.clone(),
                read_cache: ShadowReadCache { size, read_ahead },
            },
        );
        assert_eq!(
            owner.partition_read_settings(namespace),
            partitions::PartitionReadSettings::new(limit, partition_read_ahead),
            "{size:?}, {read_ahead:?}"
        );
    }
}
