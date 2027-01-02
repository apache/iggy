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

#[compio::test]
async fn given_scheduled_transfer_when_repair_catches_up_should_cancel_only_caught_up_rearms() {
    for (commit_max, repair_finished) in [(0, false), (0, true), (1, false)] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let consensus = VsrConsensus::new(
            1,
            1,
            3,
            namespace.inner(),
            bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        consensus.advance_commit_max(commit_max);
        let mut partition = IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        );
        partition.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
            peer: 0,
            retry_at: u64::from(repair_finished) + 1,
            priority: false,
            slot_deferred: false,
        });
        partition.set_repair(repair_finished.then_some(partitions::RepairSession {
            nonce: 1,
            view: 0,
            from_op: 1,
            commit_to_op: commit_max,
            fetch_to_op: commit_max,
            floor: None,
            peer: 0,
            floor_pulled_from: 0,
            idle_ticks: 0,
            requested_from: Some(1),
        }));
        owner.plane.partitions().insert(namespace, partition);

        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());

        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert_eq!(partition.consensus().is_transferring(), commit_max > 0);
        assert_eq!(partition.transfer().is_some(), commit_max > 0);
        assert!(partition.transfer_rearm.is_none());
    }
}

/// Above a committed prefix, the walk mark that the first stall round
/// records is no progress for the rounds after it.
#[compio::test]
async fn given_silent_peer_above_committed_prefix_when_budget_is_spent_should_rotate_session() {
    const COMMIT_MIN: u64 = 5;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    owner.plane.partitions().insert(
        namespace,
        repairing_backup(&bus, namespace, COMMIT_MIN, COMMIT_MIN + 3),
    );

    let mut peers = Vec::new();
    for _ in 0..=REPAIR_MAX_STALL_RETRIES {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        peers.push(partition.repair().map(|session| session.peer));
    }

    let mut expected = vec![Some(REPAIR_PRIMARY); REPAIR_MAX_STALL_RETRIES as usize];
    expected.push(Some(REPAIR_NEXT_PEER));
    assert_eq!(
        peers, expected,
        "only the round past the budget re-arms from the next replica"
    );
}

/// A deferred view change pauses the journal until history writes drain,
/// so the walk cannot commit the op this backup holds next. The primary
/// answers every re-request with one chunk from that op, here one op long,
/// and the journal holds all of it. The walk owns progress then, and a
/// rotation cannot help.
#[compio::test]
async fn given_paused_walk_with_resident_next_op_when_stall_rounds_pass_should_keep_peer() {
    const COMMIT_MAX: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut primary = VsrConsensus::new(
        1,
        REPAIR_PRIMARY,
        3,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    primary.set_view(REPAIR_VIEW);
    primary.set_log_view(REPAIR_VIEW);
    primary.init();
    primary.mark_superblock_durable(REPAIR_VIEW, REPAIR_VIEW);
    let mut origin: IggyPartition<_, HeldSuperblock> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        primary,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    origin.on_request(send_request(namespace, 1), None).await;
    let frozen = origin.log.journal().inner.repair_entry(1).unwrap();
    let served = || {
        let mut prepare = Message::<PrepareHeader>::new(frozen.len());
        prepare.as_mut_slice().copy_from_slice(frozen.as_slice());
        prepare
    };
    let mut backup = repairing_backup(&bus, namespace, 0, COMMIT_MAX);
    backup.apply_repaired_prepare(served()).await;
    assert!(backup.log.journal().inner.holds_op(1));
    backup.defer_view_transition(view_control_message(
        namespace,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_NEXT_PEER,
    ));
    partitions.insert(namespace, backup);

    for round in 0..=REPAIR_MAX_STALL_RETRIES + 1 {
        partitions
            .get_mut_by_ns(&namespace)
            .unwrap()
            .apply_repaired_prepare(served())
            .await;
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert_eq!(partition.consensus().commit_min(), 0);
        assert_eq!(
            partition.repair().map(|session| session.peer),
            Some(REPAIR_PRIMARY),
            "round {round} rotated a served session away while its own walk was paused"
        );
    }
}

/// At its commit point the backup has no walk to wait for, even when it
/// holds the next op as the head of an uncommitted suffix. A silent
/// primary that never sends the rest must still spend the budget.
#[compio::test]
async fn given_held_suffix_head_above_commit_point_when_peer_stays_silent_should_leave_peer() {
    const FETCH_TO_OP: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut primary = VsrConsensus::new(
        1,
        REPAIR_PRIMARY,
        3,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    primary.set_view(REPAIR_VIEW);
    primary.set_log_view(REPAIR_VIEW);
    primary.init();
    primary.mark_superblock_durable(REPAIR_VIEW, REPAIR_VIEW);
    let mut origin: IggyPartition<_, HeldSuperblock> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        primary,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    origin.on_request(send_request(namespace, 1), None).await;
    let frozen = origin.log.journal().inner.repair_entry(1).unwrap();
    let mut served = Message::<PrepareHeader>::new(frozen.len());
    served.as_mut_slice().copy_from_slice(frozen.as_slice());
    let mut backup = repairing_backup(&bus, namespace, 0, 0);
    backup.repair_mut().unwrap().fetch_to_op = FETCH_TO_OP;
    backup.on_replicate(served).await;
    assert!(backup.log.journal().inner.holds_op(1));
    assert_eq!(backup.consensus().commit_max(), 0);
    partitions.insert(namespace, backup);

    let mut peers = Vec::new();
    for _ in 0..=REPAIR_MAX_STALL_RETRIES {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = partitions.get_by_ns(&namespace).unwrap();
        peers.push(partition.repair().map(|session| session.peer));
    }

    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    assert!(
        peers[..budget]
            .iter()
            .all(|peer| *peer == Some(REPAIR_PRIMARY)),
        "only the round past the budget may leave the primary: {peers:?}"
    );
    assert_ne!(
        peers[budget],
        Some(REPAIR_PRIMARY),
        "a held suffix head above the commit point must still spend the budget: {peers:?}"
    );
}

/// Each peer that the ring reaches gets the whole budget, and the
/// rotations add up until the ring is spent. The walk steps around the
/// ring from the primary, so in a group of five every other replica gets
/// one session before the fourth spends the ring. Stepping back to the
/// primary after each backup alternated between two of them.
#[compio::test]
async fn given_rotated_session_when_new_peer_spends_its_budget_should_rotate_again() {
    const GROUP_OF_FIVE: u8 = 5;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    owner.plane.partitions().insert(
        namespace,
        repairing_replica(
            &bus,
            namespace,
            (REPAIR_BACKUP, GROUP_OF_FIVE),
            REPAIR_PRIMARY,
            LAGGING_COMMIT_MIN,
            LAGGING_COMMIT_MAX,
        ),
    );

    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let mut expected = vec![(Some(REPAIR_PRIMARY), None); budget];
    let ring_after_primary = (1..GROUP_OF_FIVE)
        .map(|step| (REPAIR_PRIMARY + step) % GROUP_OF_FIVE)
        .filter(|&peer| peer != REPAIR_BACKUP);
    for peer in ring_after_primary {
        expected.extend(vec![(Some(peer), None); budget + 1]);
    }
    expected.push((None, Some(REPAIR_PRIMARY)));
    let observed = stall_rounds(&owner, namespace, expected.len()).await;

    assert_eq!(
        observed, expected,
        "each other replica must spend a whole budget until the fourth session spends the ring"
    );
}

/// Once the sessions that spent their budget reach the number of other
/// replicas, no peer is left to try. A backup that still misses committed
/// ops then transfers from the primary, the only replica that serves one,
/// and not one round earlier. A group of two spends its ring at the first
/// exhaustion.
#[compio::test]
async fn given_silent_peers_when_backup_spends_the_ring_should_transfer_from_primary() {
    let transfer = (None, Some(REPAIR_PRIMARY));
    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let mut next_peer_rounds = vec![(Some(REPAIR_NEXT_PEER), None); budget + 1];
    next_peer_rounds.push(transfer);
    let mut observed = Vec::new();
    let mut expected = Vec::new();
    for (backup, replica_count, after_budget) in [
        (PAIR_BACKUP, 2, vec![transfer]),
        (REPAIR_BACKUP, 3, next_peer_rounds),
    ] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(1);
        let namespace = IggyNamespace::new(0, 0, 0);
        owner.plane.partitions().insert(
            namespace,
            repairing_replica(
                &bus,
                namespace,
                (backup, replica_count),
                REPAIR_PRIMARY,
                LAGGING_COMMIT_MIN,
                LAGGING_COMMIT_MAX,
            ),
        );

        let mut rounds = vec![(Some(REPAIR_PRIMARY), None); budget];
        rounds.extend(after_budget);
        let stalls = stall_rounds(&owner, namespace, rounds.len()).await;
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        observed.push((
            replica_count,
            stalls,
            partition.consensus().state_transfer_stage(),
        ));
        expected.push((replica_count, rounds, StateTransferStage::AwaitingTarget));
    }

    assert_eq!(
        observed, expected,
        "per group size: (repair peer, transfer peer) per round, then the stage"
    );
}

/// Progress in the middle of the ring restarts the rotations with the
/// budget, so the ring is not spent: once the peer the ring reached spends
/// its budget again, the session rotates instead of converting. A new
/// frame above a hole is progress, so is a frame that a pause keeps out
/// of the journal, and so is a walk over an op that arrived on the live
/// path. The walk lands in the round after it, so that round charges
/// nothing.
#[compio::test]
async fn given_progress_in_the_middle_of_the_ring_when_rounds_resume_should_restart_budget() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Progress {
        Frame,
        PausedFrame,
        Walk,
    }
    // Op 3 never arrives, so no kind of progress closes the window.
    const COMMIT_MAX: u64 = 3;
    for progress in [Progress::Frame, Progress::PausedFrame, Progress::Walk] {
        let walk = progress == Progress::Walk;
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(1);
        let partitions = owner.plane.partitions();
        let namespace = IggyNamespace::new(0, 0, 0);
        let mut prepares = primary_prepares(&bus, namespace, 2).await;
        let above_hole = prepares.pop().unwrap();
        let next_op = prepares.pop().unwrap();
        partitions.insert(namespace, repairing_backup(&bus, namespace, 0, COMMIT_MAX));
        let budget = REPAIR_MAX_STALL_RETRIES as usize;

        let mut observed = stall_rounds(&owner, namespace, budget + 1).await;
        let backup = partitions.get_mut_by_ns(&namespace).unwrap();
        match progress {
            Progress::Frame => {
                backup.apply_repaired_prepare(above_hole).await;
            }
            // A transfer stage is one of the pauses.
            Progress::PausedFrame => {
                let op = above_hole.header().op;
                backup.consensus().begin_state_transfer_await();
                backup.apply_repaired_prepare(above_hole).await;
                backup
                    .consensus()
                    .set_state_transfer_stage(StateTransferStage::Idle);
                assert!(!backup.log.journal().inner.holds_op(op));
            }
            Progress::Walk => backup.on_replicate(next_op).await,
        }
        let rounds_to_exhaustion = budget + 1 + usize::from(walk);
        observed.extend(stall_rounds(&owner, namespace, rounds_to_exhaustion).await);

        let mut expected = vec![(Some(REPAIR_PRIMARY), None); budget];
        expected.extend(vec![(Some(REPAIR_NEXT_PEER), None); rounds_to_exhaustion]);
        expected.push((Some(REPAIR_PRIMARY), None));
        assert_eq!(
            observed, expected,
            "{progress:?} in the middle of the ring must restart the budget and the rotations"
        );
        assert_eq!(
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .commit_min(),
            u64::from(walk)
        );
    }
}

/// A spent ring that cannot convert never arms a transfer. A primary has no
/// primary to transfer from, so it keeps rotating at the pace of the
/// budget, one rotation per spent budget. A backup with a scheduled re-arm
/// leaves recovery to the re-arm, so its spent session ends without a
/// successor.
#[compio::test]
async fn given_ring_that_cannot_convert_when_ring_is_spent_should_never_arm_a_transfer() {
    const REARM_BACKOFF_TICKS: u32 = 1024;
    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    for (case, replica, peer, successor) in [
        (
            "a backup waiting to re-arm",
            REPAIR_BACKUP,
            REPAIR_PRIMARY,
            None,
        ),
        (
            "a primary",
            REPAIR_PRIMARY,
            REPAIR_BACKUP,
            Some(REPAIR_NEXT_PEER),
        ),
    ] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(1);
        let namespace = IggyNamespace::new(0, 0, 0);
        let mut partition = repairing_replica(
            &bus,
            namespace,
            (replica, 3),
            peer,
            LAGGING_COMMIT_MIN,
            LAGGING_COMMIT_MAX,
        );
        if replica != REPAIR_PRIMARY {
            partition.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
                peer: REPAIR_PRIMARY,
                retry_at: u64::from(REARM_BACKOFF_TICKS) + 1,
                priority: false,
                slot_deferred: false,
            });
        }
        owner.plane.partitions().insert(namespace, partition);

        let mut expected = vec![(Some(peer), None); budget];
        expected.extend(vec![(successor, None); budget + 1]);
        expected.push((successor.map(|_| peer), None));
        let observed = stall_rounds(&owner, namespace, expected.len()).await;

        assert_eq!(
            observed, expected,
            "{case} must rotate only without a scheduled re-arm and never arm a transfer"
        );
    }
}

/// A prefix read that has not landed by its bound is asked to stop. The
/// pull waits until the read lands, so the read frees its artifact buffer
/// before the pull fetches the whole artifact into a new one. The pull
/// then asks for the whole artifact while the serving offer still lives
/// and burns no retry of the peer. From then on the stall sweep runs as
/// for any pull.
#[compio::test]
async fn given_a_prefix_read_that_does_not_land_by_its_bound_when_it_lands_should_pull_the_artifact_whole()
 {
    const INCARNATION: u64 = 7;
    const NONCE: u128 = 7;
    const RETRY_TICKS: u32 = 2;
    const OFFSETS: &[u8] = b"offsets";
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&requests);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestStateChunk {
            let request = Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = request.header();
            captured
                .borrow_mut()
                .push((header.artifact, header.offset, header.len));
        }
        Ok(())
    }));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(RETRY_TICKS);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let segment = send_request(namespace, 1).body().to_vec();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    partition.set_created_revision(INCARNATION);
    partition.set_partition_dir(directory.path().to_str().unwrap().to_owned());
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    partition.set_transfer(Some(PartitionTransferSession {
        nonce: NONCE,
        peer: REPAIR_PRIMARY,
        commit_op: 0,
        offer_view: 0,
        artifacts: vec![
            TransferArtifact::Pending(ArtifactProgress {
                entry: StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, &segment),
                buf: Vec::new(),
            }),
            TransferArtifact::Pending(ArtifactProgress {
                entry: StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, OFFSETS),
                buf: Vec::new(),
            }),
        ],
        target_accepted: true,
        hash_seals: false,
        idle_ticks: 0,
        spill: None,
        scan: None,
        seed: Some(PrefixSeed::Reading {
            artifact: 0,
            read: LocalWork::default(),
        }),
        pulled_len: 0,
        slot: partitions.transfer_slot(),
    }));
    partitions.insert(namespace, partition);
    let bound =
        RETRY_TICKS * crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE / crate::LOCAL_WORK_WAIT_DIVISOR;
    let whole = (0, 0, u32::try_from(segment.len()).unwrap());

    stall_rounds(&owner, namespace, bound as usize).await;
    assert!(
        requests.borrow().is_empty(),
        "the pull must wait for its read"
    );
    let read = || {
        let Some(PrefixSeed::Reading { read, .. }) = &partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .unwrap()
            .seed
        else {
            panic!("the session must keep the read until it lands");
        };
        read
    };
    assert!(!read().stop(), "the bound must ask the read to stop");
    stall_rounds(&owner, namespace, RETRY_TICKS as usize).await;
    assert!(
        requests.borrow().is_empty(),
        "the pull must not fetch the artifact while the stopped read holds its buffer"
    );
    *read().result.borrow_mut() = Some(Err(io::Error::new(
        io::ErrorKind::Interrupted,
        "the transfer gave up this prefix read",
    )));
    stall_rounds(&owner, namespace, 1).await;
    assert_eq!(
        *requests.borrow(),
        [whole],
        "the pull must ask for the whole artifact once the read lands"
    );
    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer_attempts(),
        0,
        "a slow local read must not burn a retry of the peer"
    );
    stall_rounds(&owner, namespace, RETRY_TICKS as usize).await;
    assert_eq!(
        (
            requests.borrow().clone(),
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .transfer_attempts()
        ),
        (vec![whole, whole], 1),
        "the stall sweep must re-request the whole artifact after the bound"
    );

    let size = size_of::<StateChunkHeader>() + segment.len();
    let mut chunk = Message::<StateChunkHeader>::new(size);
    chunk.as_mut_slice()[size_of::<StateChunkHeader>()..].copy_from_slice(&segment);
    let chunk = chunk.transmute_header(|_, header: &mut StateChunkHeader| {
        header.command = Command::StateChunk;
        header.size = u32::try_from(size).unwrap();
        header.cluster = 1;
        header.group = namespace.inner();
        header.replica = REPAIR_PRIMARY;
        header.partition_incarnation = INCARNATION;
        header.nonce = NONCE;
        header.seal();
    });
    owner.on_message(MessageBag::StateChunk(chunk)).await;
    settle_transfer_spill(&owner, namespace).await;

    let session = partitions
        .get_by_ns(&namespace)
        .unwrap()
        .transfer()
        .unwrap();
    assert!(
        matches!(session.artifacts[0], TransferArtifact::Staged(_)),
        "the whole pull must stage the artifact"
    );
    assert_eq!(
        requests.borrow().last(),
        Some(&(1, 0, u32::try_from(OFFSETS.len()).unwrap())),
        "the session must go on to its next artifact"
    );
}

/// The I/O turn that hands a landed prefix read to the pull leaves the
/// ready queue. The partition takes another turn, so I/O work that the
/// read went ahead of does not wait for the next notification.
#[compio::test]
async fn given_a_landed_prefix_read_when_its_turn_resumes_the_pull_should_keep_the_partition_ready()
{
    let bus = Rc::new(IggyMessageBus::new(0));
    bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    partition.set_transfer(Some(PartitionTransferSession {
        nonce: 1,
        peer: REPAIR_PRIMARY,
        commit_op: 0,
        offer_view: 0,
        artifacts: vec![TransferArtifact::Pending(ArtifactProgress {
            entry: StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, b"segment"),
            buf: Vec::new(),
        })],
        target_accepted: true,
        hash_seals: false,
        idle_ticks: 0,
        spill: None,
        scan: None,
        seed: Some(PrefixSeed::Reading {
            artifact: 0,
            read: LocalWork {
                result: Rc::new(RefCell::new(Some(Err(io::Error::other("the read failed"))))),
                ..LocalWork::default()
            },
        }),
        pulled_len: 0,
        slot: partitions.transfer_slot(),
    }));
    partitions.insert(namespace, partition);
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    while let Some((ready, incarnation)) = owner.partition_io.head() {
        owner.partition_io.pop_ready(ready, incarnation);
    }
    let incarnation = partitions.get_io_owner(&namespace).unwrap().incarnation();
    partitions.get_io_owner(&namespace).unwrap().notify_io();

    owner.service_partition_io().await;

    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .unwrap()
            .seed
            .is_none(),
        "the turn must hand the landed read to the pull"
    );
    assert_eq!(
        owner.partition_io.head(),
        Some((namespace, incarnation)),
        "the partition must keep a turn for the work that the read went ahead of"
    );
}

/// A spent ring rotates as before, here dropping the session of a group
/// of two, when a transfer cannot take over. A scheduled re-arm keeps its
/// backoff, a busy stage belongs to the transfer in flight, a session can
/// outlive its stage when an election clears the stage, and a transfer
/// carries no uncommitted suffix.
/// A reuse scan that outlives its bound is asked to stop. The pull still
/// waits until the task lands, because the scan writes the staging names
/// that the pull spills to. It then fetches every segment that the scan did
/// not reuse and finishes. The wait burns no retry of the peer.
#[compio::test]
async fn given_a_reuse_scan_that_does_not_land_by_its_bound_when_it_lands_should_pull_the_rest_and_finish()
 {
    let receiver = scanning_receiver();
    let bound = SCANNING_RETRY_TICKS * crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE
        / crate::LOCAL_WORK_WAIT_DIVISOR;
    let partitions = receiver.owner.plane.partitions();
    let session = || {
        partitions
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer()
    };

    stall_rounds(&receiver.owner, receiver.namespace, bound as usize).await;
    assert!(
        receiver.requests.borrow().is_empty(),
        "the pull must wait for its scan"
    );
    let scan = session().unwrap().scan.as_ref().unwrap();
    assert!(!scan.stop(), "the bound must ask the scan to stop");
    *scan.result.borrow_mut() = Some(ReuseScanned::default());
    stall_rounds(&receiver.owner, receiver.namespace, 1).await;
    assert_eq!(
        *receiver.requests.borrow(),
        [(0, 0, u32::try_from(receiver.segment.len()).unwrap())],
        "the pull must fetch the segment that the scan did not reuse"
    );
    receiver
        .owner
        .on_message(MessageBag::StateChunk(receiver.chunk(0, &receiver.segment)))
        .await;
    settle_transfer_spill(&receiver.owner, receiver.namespace).await;
    receiver
        .owner
        .on_message(MessageBag::StateChunk(receiver.chunk(1, SCANNING_OFFSETS)))
        .await;

    assert_eq!(
        receiver.requests.borrow().last(),
        Some(&(1, 0, u32::try_from(SCANNING_OFFSETS.len()).unwrap())),
    );
    assert!(
        session().is_none(),
        "the session must finish its pull and hand it to the install"
    );
    assert_eq!(
        partitions
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer_attempts(),
        0,
        "a slow scan must not burn a retry of the peer"
    );
}

#[compio::test]
async fn given_local_transfer_work_when_ticks_pass_should_refresh_the_same_offer() {
    let receiver = scanning_receiver();
    stall_rounds(
        &receiver.owner,
        receiver.namespace,
        3 * SCANNING_RETRY_TICKS as usize,
    )
    .await;

    assert_eq!(
        *receiver.offer_requests.borrow(),
        [(
            receiver.namespace.inner(),
            SCANNING_INCARNATION,
            SCANNING_NONCE
        ); 3],
        "local work must renew the accepted offer instead of minting a new session"
    );
    assert_eq!(
        receiver
            .owner
            .plane
            .partitions()
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer_attempts(),
        0,
        "waiting for local I/O must not spend the peer's retry budget"
    );
}

#[compio::test]
async fn given_a_completed_artifact_when_receiving_its_last_chunk_should_queue_staging() {
    let receiver = scanning_receiver();
    let partitions = receiver.owner.plane.partitions();
    *partitions
        .get_by_ns(&receiver.namespace)
        .unwrap()
        .transfer()
        .unwrap()
        .scan
        .as_ref()
        .unwrap()
        .result
        .borrow_mut() = Some(ReuseScanned::default());
    receiver
        .owner
        .on_partition_transfer_progress(receiver.namespace.inner())
        .await;

    receiver
        .owner
        .on_message(MessageBag::StateChunk(receiver.chunk(0, &receiver.segment)))
        .await;

    assert!(
        !receiver
            .directory
            .path()
            .join("00000000000000000000.log.staging")
            .exists(),
        "receiving a chunk must return before staging I/O runs on the shard pump"
    );
    settle_transfer_spill(&receiver.owner, receiver.namespace).await;
    assert!(matches!(
        partitions
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer()
            .unwrap()
            .artifacts[0],
        TransferArtifact::Staged(_)
    ));
}

/// The pull neither requests nor spills while its reuse scan runs, and the
/// wait burns no retry of the peer. Once the scan lands, the pull fetches
/// only what the scan did not reuse.
#[compio::test]
async fn given_a_running_reuse_scan_when_the_pull_progresses_should_request_nothing_until_it_lands()
{
    let receiver = scanning_receiver();
    let partitions = receiver.owner.plane.partitions();
    let session = || {
        partitions
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer()
            .unwrap()
    };

    receiver
        .owner
        .on_partition_transfer_progress(receiver.namespace.inner())
        .await;
    stall_rounds(
        &receiver.owner,
        receiver.namespace,
        2 * SCANNING_RETRY_TICKS as usize,
    )
    .await;
    assert!(
        receiver.requests.borrow().is_empty(),
        "the pull must wait for its scan"
    );
    assert_eq!(
        partitions
            .get_by_ns(&receiver.namespace)
            .unwrap()
            .transfer_attempts(),
        0,
        "a running scan must not burn a retry of the peer"
    );
    let adopted = StagedSegmentMeta {
        start_offset: 0,
        end_offset: 0,
        index_size: 0,
        size: receiver.segment.len() as u64,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        log_staging: PathBuf::new(),
        index_staging: PathBuf::new(),
        checksum: 0,
        hashes: None,
        linked: false,
        gap_start: None,
        holds_placed: false,
    };
    let mut scanned = ReuseScanned::default();
    scanned.reused.push((0, adopted));
    *session().scan.as_ref().unwrap().result.borrow_mut() = Some(scanned);
    stall_rounds(&receiver.owner, receiver.namespace, 1).await;

    assert_eq!(
        *receiver.requests.borrow(),
        [(1, 0, u32::try_from(SCANNING_OFFSETS.len()).unwrap())],
        "the pull must fetch only what the scan did not reuse"
    );
    assert!(matches!(
        session().artifacts[0],
        TransferArtifact::Staged(_)
    ));
}

#[compio::test]
async fn given_transfer_that_cannot_take_over_when_ring_is_spent_should_rotate_instead_of_arming() {
    const REARM_BACKOFF_TICKS: u32 = 1024;
    const TRANSFER_NONCE: u128 = 7;
    const SUFFIX_OPS: u64 = 2;
    type Setup = fn(&mut IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>);
    let cases: [(&str, u64, Setup); 4] = [
        ("an uncommitted suffix", LAGGING_COMMIT_MIN, |partition| {
            if let Some(session) = partition.repair_mut() {
                session.fetch_to_op = session.commit_to_op + SUFFIX_OPS;
            }
        }),
        ("a scheduled re-arm", LAGGING_COMMIT_MAX, |partition| {
            partition.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
                peer: REPAIR_PRIMARY,
                retry_at: u64::from(REARM_BACKOFF_TICKS) + 1,
                priority: false,
                slot_deferred: false,
            });
        }),
        ("a transfer stage", LAGGING_COMMIT_MAX, |partition| {
            partition.consensus().begin_state_transfer_await();
        }),
        ("a transfer session", LAGGING_COMMIT_MAX, |partition| {
            partition.set_transfer(Some(PartitionTransferSession {
                nonce: TRANSFER_NONCE,
                peer: REPAIR_PRIMARY,
                commit_op: 0,
                offer_view: 0,
                artifacts: Vec::new(),
                target_accepted: false,
                hash_seals: false,
                idle_ticks: 0,
                spill: None,
                scan: None,
                seed: None,
                pulled_len: 0,
                slot: partitions::state_transfer::TransferSlot::new(&Rc::default()),
            }));
        }),
    ];
    let transfer_state = |partition: &IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>| {
        (
            partition.transfer().map(|session| session.nonce),
            partition.consensus().state_transfer_stage(),
            partition.transfer_rearm.is_some(),
        )
    };
    for (case, commit_max, setup) in cases {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(1);
        let namespace = IggyNamespace::new(0, 0, 0);
        let mut backup = repairing_replica(
            &bus,
            namespace,
            (PAIR_BACKUP, 2),
            REPAIR_PRIMARY,
            LAGGING_COMMIT_MIN,
            commit_max,
        );
        setup(&mut backup);
        let before = transfer_state(&backup);
        owner.plane.partitions().insert(namespace, backup);

        let budget = REPAIR_MAX_STALL_RETRIES as usize;
        let observed = stall_rounds(&owner, namespace, budget + 1).await;

        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        let mut expected = vec![Some(REPAIR_PRIMARY); budget];
        expected.push(None);
        assert_eq!(
            (
                observed
                    .iter()
                    .map(|(repair, _)| *repair)
                    .collect::<Vec<_>>(),
                transfer_state(partition),
            ),
            (expected, before),
            "{case} must keep the spent ring from arming a transfer"
        );
    }
}

/// One sweep spends the ring of more groups than the shard has transfer
/// slots. The first groups take the slots, and every other group defers:
/// it keeps its repair session, schedules a re-arm and leaves the stage
/// idle. The next round re-requests from the same peer.
#[compio::test]
async fn given_more_spent_rings_than_transfer_slots_when_one_sweep_spends_them_should_defer_the_rest()
 {
    const LAGGING_GROUPS: usize = 5;
    let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..LAGGING_GROUPS)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for &namespace in &namespaces {
        partitions.insert(
            namespace,
            repairing_replica(
                &bus,
                namespace,
                (PAIR_BACKUP, 2),
                REPAIR_PRIMARY,
                LAGGING_COMMIT_MIN,
                LAGGING_COMMIT_MAX,
            ),
        );
    }
    let recovery = |namespace: &IggyNamespace| {
        let partition = partitions.get_by_ns(namespace).unwrap();
        (
            partition.transfer().map(|session| session.peer),
            partition.transfer_rearm.is_some(),
            partition.repair().map(|session| session.peer),
            partition.consensus().state_transfer_stage(),
        )
    };
    let armed = (
        Some(REPAIR_PRIMARY),
        false,
        None,
        StateTransferStage::AwaitingTarget,
    );
    let deferred = (None, true, Some(REPAIR_PRIMARY), StateTransferStage::Idle);

    for _ in 0..=REPAIR_MAX_STALL_RETRIES {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let spent: Vec<_> = namespaces.iter().map(recovery).collect();
    let deferred_groups: Vec<_> = namespaces
        .iter()
        .filter(|namespace| recovery(namespace) == deferred)
        .collect();
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());

    assert_eq!(
        (
            spent.iter().filter(|&&state| state == armed).count(),
            deferred_groups.len(),
            deferred_groups
                .iter()
                .all(|namespace| recovery(namespace) == deferred),
        ),
        (cap, LAGGING_GROUPS - cap, true),
        "(armed, deferred, deferred groups unchanged a round later) per group: {spent:?}"
    );
}

/// A lagging replica of a tiered topic, its node's store state set as
/// given, armed for a transfer against the primary.
async fn arm_transfer_with_store(
    tiered: bool,
    store_usable: bool,
) -> (IoTestShard, TaggedSender, IggyNamespace) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let frontier = owner.plane.metadata().applied_frontier();
    frontier.set_tiered_storage_ready(true);
    frontier.set_store_identity_verified(store_usable);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut partition = repairing_replica(
        &bus,
        namespace,
        (PAIR_BACKUP, 2),
        REPAIR_PRIMARY,
        LAGGING_COMMIT_MIN,
        LAGGING_COMMIT_MAX,
    );
    partition.set_runtime_options(TopicRuntimeOptions {
        tiered_storage: tiered,
        ..Default::default()
    });
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, partition);
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.consensus().begin_state_transfer_await();
    owner
        .arm_partition_transfer(partition, REPAIR_PRIMARY)
        .await;
    (owner, sender, namespace)
}

/// (transfer peer, re-arm pending, stage) of the partition at `namespace`.
fn transfer_arm_state(
    owner: &IoTestShard,
    namespace: IggyNamespace,
) -> (Option<u8>, bool, StateTransferStage) {
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    (
        partition.transfer().map(|session| session.peer),
        partition.transfer_rearm.is_some(),
        partition.consensus().state_transfer_stage(),
    )
}

#[compio::test]
async fn given_tiered_partition_when_store_is_not_usable_should_not_request_transfer() {
    let (owner, _sender, namespace) = Box::pin(arm_transfer_with_store(true, false)).await;

    assert_eq!(
        transfer_arm_state(&owner, namespace),
        (None, true, StateTransferStage::Idle)
    );
    assert_eq!(owner.plane.partitions().transfers_inflight(), 0);
}

#[compio::test]
async fn given_tiered_partition_waiting_for_store_when_store_becomes_usable_should_request_transfer()
 {
    let (owner, _sender, namespace) = Box::pin(arm_transfer_with_store(true, false)).await;
    for _ in 0..4 {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    assert_eq!(
        transfer_arm_state(&owner, namespace),
        (None, true, StateTransferStage::Idle),
        "the partition must keep waiting while the store is not usable"
    );

    owner
        .plane
        .metadata()
        .applied_frontier()
        .set_store_identity_verified(true);
    for _ in 0..4 {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        if transfer_arm_state(&owner, namespace).0.is_some() {
            break;
        }
    }

    assert_eq!(
        transfer_arm_state(&owner, namespace),
        (
            Some(REPAIR_PRIMARY),
            false,
            StateTransferStage::AwaitingTarget
        )
    );
}

#[compio::test]
async fn given_partition_not_tiered_when_store_is_not_usable_should_request_transfer() {
    let (owner, _sender, namespace) = Box::pin(arm_transfer_with_store(false, false)).await;

    assert_eq!(
        transfer_arm_state(&owner, namespace),
        (
            Some(REPAIR_PRIMARY),
            false,
            StateTransferStage::AwaitingTarget
        )
    );
}

/// Every path that ends a session frees its transfer slot, a partition
/// removed during its transfer included. So the count matches a scan of
/// the table, and a group deferred at the cap arms once a slot frees.
#[compio::test]
async fn given_full_transfer_slots_when_sessions_end_should_free_their_slots() {
    let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..=cap)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for &namespace in &namespaces {
        partitions.insert(
            namespace,
            repairing_replica(
                &bus,
                namespace,
                (PAIR_BACKUP, 2),
                REPAIR_PRIMARY,
                LAGGING_COMMIT_MIN,
                LAGGING_COMMIT_MAX,
            ),
        );
    }
    let counted = || {
        let sessions = namespaces
            .iter()
            .filter_map(|namespace| partitions.get_by_ns(namespace))
            .filter(|partition| partition.transfer().is_some())
            .count();
        (partitions.transfers_inflight(), sessions)
    };
    for &namespace in &namespaces {
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        partition.consensus().begin_state_transfer_await();
        owner
            .arm_partition_transfer(partition, REPAIR_PRIMARY)
            .await;
    }
    let deferred = namespaces[cap];
    assert!(
        partitions
            .get_by_ns(&deferred)
            .unwrap()
            .transfer()
            .is_none()
    );
    assert_eq!(counted(), (cap, cap));

    let failed = partitions.get_mut_by_ns(&namespaces[0]).unwrap();
    owner
        .abandon_or_rearm_partition_transfer(failed, REPAIR_PRIMARY)
        .await;
    assert_eq!(counted(), (cap - 1, cap - 1));
    assert!(partitions.remove(&namespaces[1]).is_some());
    assert_eq!(counted(), (cap - 2, cap - 2));

    let partition = partitions.get_mut_by_ns(&deferred).unwrap();
    partition.consensus().begin_state_transfer_await();
    owner
        .arm_partition_transfer(partition, REPAIR_PRIMARY)
        .await;
    assert!(
        partitions
            .get_by_ns(&deferred)
            .unwrap()
            .transfer()
            .is_some()
    );
    assert_eq!(counted(), (cap - 1, cap - 1));
}

/// A session that the ring drops without a successor leaves the gap to
/// the detector, which re-arms the same peer after its debounce. That
/// session gets the whole budget too, so a peer that answers slower than
/// one retry interval still gets its answer in.
#[compio::test]
async fn given_session_dropped_without_successor_when_detector_re_arms_should_keep_whole_budget() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let namespace = IggyNamespace::new(0, 0, 0);
    owner.plane.partitions().insert(
        namespace,
        repairing_replica(
            &bus,
            namespace,
            (REPAIR_PRIMARY, 2),
            PAIR_BACKUP,
            LAGGING_COMMIT_MIN,
            LAGGING_COMMIT_MAX,
        ),
    );

    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let session = (Some(PAIR_BACKUP), None);
    let mut expected = vec![session; budget];
    expected.extend(vec![(None, None); REPAIR_GAP_DEBOUNCE_TICKS_MIN as usize]);
    expected.extend(vec![session; budget + 1]);
    expected.push((None, None));
    let observed = stall_rounds(&owner, namespace, expected.len()).await;

    assert_eq!(
        observed, expected,
        "the session that the detector re-arms must get the whole budget"
    );
}

/// A scheduled re-arm counts down in every round that does not rotate.
/// With a retry interval of one tick, a spent ring that cannot convert
/// still rotates only once per budget, so the re-arm fires and arms the
/// transfer.
#[compio::test]
async fn given_scheduled_re_arm_when_stall_rounds_run_every_tick_should_arm_transfer() {
    const REARM_BACKOFF_TICKS: u32 = 20;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut backup = repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
    backup.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
        peer: REPAIR_PRIMARY,
        retry_at: u64::from(REARM_BACKOFF_TICKS) + 1,
        priority: false,
        slot_deferred: false,
    });
    owner.plane.partitions().insert(namespace, backup);

    let observed = stall_rounds(&owner, namespace, 2 * REARM_BACKOFF_TICKS as usize).await;

    assert!(
        observed.contains(&(None, Some(REPAIR_PRIMARY))),
        "the re-arm must fire within twice its backoff: {observed:?}"
    );
}

/// A repair moves to the primary once its peer serves a prepare that the
/// view log does not vouch for. The floor that the replaced peer compacted
/// to says nothing about the primary, and kept, it would turn the repair
/// into a state transfer.
#[compio::test]
async fn given_a_repair_floor_of_another_peer_when_the_repair_moves_to_the_primary_should_drop_the_floor()
 {
    const FLOOR: u64 = LAGGING_COMMIT_MIN + 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut backup = repairing_replica(
        &bus,
        namespace,
        (REPAIR_BACKUP, 3),
        REPAIR_NEXT_PEER,
        LAGGING_COMMIT_MIN,
        LAGGING_COMMIT_MAX,
    );
    let session = backup.repair_mut().unwrap();
    session.floor = Some(FLOOR);
    session.floor_pulled_from = FLOOR + 1;

    owner.retarget_partition_repair(&mut backup).await;

    let session = backup.repair().unwrap();
    assert_eq!(
        (session.peer, session.floor, session.floor_pulled_from),
        (REPAIR_PRIMARY, None, 0),
        "(peer, floor, floor pulled from)"
    );
}

const SCANNING_INCARNATION: u64 = 7;

const SCANNING_NONCE: u128 = 7;

const SCANNING_RETRY_TICKS: u32 = 2;

const SCANNING_OFFSETS: &[u8] = b"offsets";

/// A receiver whose session waits for a reuse scan before it pulls a
/// segment and an offsets artifact from `REPAIR_PRIMARY`.
struct ScanningReceiver {
    owner: IoTestShard,
    _sender: TaggedSender,
    /// `(artifact, offset, len)` of each chunk request that it sends.
    requests: Rc<RefCell<Vec<(u32, u64, u32)>>>,
    offer_requests: Rc<RefCell<Vec<(u64, u64, u128)>>>,
    namespace: IggyNamespace,
    segment: Vec<u8>,
    directory: tempfile::TempDir,
}

impl ScanningReceiver {
    fn chunk(&self, artifact: u32, payload: &[u8]) -> Message<StateChunkHeader> {
        whole_artifact_chunk(
            self.namespace,
            SCANNING_NONCE,
            SCANNING_INCARNATION,
            artifact,
            payload,
        )
    }
}

fn scanning_receiver() -> ScanningReceiver {
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&requests);
    let offer_requests = Rc::new(RefCell::new(Vec::new()));
    let captured_offers = Rc::clone(&offer_requests);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RequestStateChunk {
            let request = Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = request.header();
            captured
                .borrow_mut()
                .push((header.artifact, header.offset, header.len));
        } else if message.header().command == Command::RequestStateTransfer {
            let request = Message::<RequestStateTransferHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = request.header();
            captured_offers.borrow_mut().push((
                header.group,
                header.partition_incarnation,
                header.nonce,
            ));
        }
        Ok(())
    }));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(SCANNING_RETRY_TICKS);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let segment = send_request(namespace, 1).body().to_vec();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    partition.set_created_revision(SCANNING_INCARNATION);
    partition.set_partition_dir(directory.path().to_str().unwrap().to_owned());
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    partition
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    partition.set_transfer(Some(PartitionTransferSession {
        nonce: SCANNING_NONCE,
        peer: REPAIR_PRIMARY,
        commit_op: 0,
        offer_view: 0,
        artifacts: vec![
            TransferArtifact::Pending(ArtifactProgress {
                entry: StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, &segment),
                buf: Vec::new(),
            }),
            TransferArtifact::Pending(ArtifactProgress {
                entry: StateArtifact::for_bytes(
                    artifact_kind::CONSUMER_OFFSETS,
                    0,
                    SCANNING_OFFSETS,
                ),
                buf: Vec::new(),
            }),
        ],
        target_accepted: true,
        hash_seals: false,
        idle_ticks: 0,
        spill: None,
        scan: Some(LocalWork::default()),
        seed: None,
        pulled_len: 0,
        slot: partitions.transfer_slot(),
    }));
    partitions.insert(namespace, partition);
    ScanningReceiver {
        owner,
        _sender: sender,
        requests,
        offer_requests,
        namespace,
        segment,
        directory,
    }
}

async fn settle_transfer_spill(owner: &IoTestShard, namespace: IggyNamespace) {
    const TURNS_MAX: usize = 1024;
    for _ in 0..TURNS_MAX {
        let pending = owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .and_then(|partition| partition.transfer())
            .is_some_and(|session| session.spill.is_some());
        if !pending {
            return;
        }
        compio::runtime::time::sleep(Duration::from_millis(1)).await;
        owner
            .on_partition_transfer_progress(namespace.inner())
            .await;
    }
    panic!("the queued spill did not settle");
}

/// A descriptor that carries a segment chain makes the receiver hash every
/// segment it stages, so that the install can compare each one with the seal
/// its chain records. A chainless descriptor stages the same segment bare.
#[compio::test]
async fn given_an_accepted_descriptor_when_its_segment_spills_should_hash_it_only_with_a_chain() {
    const OFFSETS: &[u8] = b"offsets";
    for (with_chain, case) in [(true, "a chained offer"), (false, "a chainless offer")] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = capture_sent_frames(&bus);
        connect_replica_on(&bus, REPAIR_PRIMARY, 1);
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let directory = tempfile::tempdir().unwrap();
        let segment = send_request(namespace, 1).body().to_vec();
        let partitions = owner.plane.partitions();
        partitions.remove(&namespace).unwrap();
        let mut receiver =
            repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
        receiver.set_repair(None);
        receiver.set_partition_dir(directory.path().to_str().unwrap().to_owned());
        receiver.consensus().begin_state_transfer_await();
        partitions.insert(namespace, receiver);
        let receiver = partitions.get_mut_by_ns(&namespace).unwrap();
        owner.arm_partition_transfer(receiver, REPAIR_PRIMARY).await;
        let (nonce, incarnation) = {
            let receiver = partitions.get_by_ns(&namespace).unwrap();
            (
                receiver.transfer().unwrap().nonce,
                receiver.created_revision(),
            )
        };
        let (chain, seal_hashes) = if with_chain {
            let (chain, hashes) = chain_sealing(namespace, incarnation, &segment).await;
            (Some(chain), Some(hashes))
        } else {
            (None, None)
        };
        let mut entries = vec![StateArtifact::for_bytes(
            artifact_kind::SEGMENT_LOG,
            0,
            &segment,
        )];
        entries.extend(chain.map(|chain| {
            StateArtifact::for_bytes(artifact_kind::SEGMENT_CHAIN, 0, &chain.encode())
        }));
        entries.push(StateArtifact::for_bytes(
            artifact_kind::CONSUMER_OFFSETS,
            0,
            OFFSETS,
        ));
        owner
            .on_message(MessageBag::StateTransferTarget(offered_descriptor(
                namespace,
                nonce,
                incarnation,
                &entries,
            )))
            .await;
        let request = compio::time::timeout(REPLY_DEADLINE, async {
            loop {
                if let Some(frame) = sent
                    .borrow()
                    .iter()
                    .find(|frame| frame.header().command == Command::RequestStateChunk)
                {
                    break frame
                        .clone()
                        .try_into_typed::<RequestStateChunkHeader>()
                        .unwrap();
                }
                compio::runtime::time::sleep(Duration::from_millis(1)).await;
                owner
                    .on_partition_transfer_progress(namespace.inner())
                    .await;
            }
        })
        .await
        .expect("the receiver must request the missing segment");
        let header = request.header();
        assert_eq!(
            (header.group, header.partition_incarnation, header.nonce),
            (namespace.inner(), incarnation, nonce)
        );
        assert_eq!(
            (header.artifact, header.offset, header.len),
            (0, 0, u32::try_from(segment.len()).unwrap())
        );
        owner
            .on_message(MessageBag::StateChunk(whole_artifact_chunk(
                namespace,
                nonce,
                incarnation,
                header.artifact,
                &segment,
            )))
            .await;
        settle_transfer_spill(&owner, namespace).await;
        let session = partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .unwrap();
        let TransferArtifact::Staged(staged) = &session.artifacts[0] else {
            panic!("{case}: the requested segment was not staged");
        };
        assert_eq!(
            staged.hashes, seal_hashes,
            "{case}: the staged segment must carry the hashes of its seal, and none without a chain"
        );
    }
}

/// The offer of `REPAIR_PRIMARY` in [`REPAIR_VIEW`] to the session `nonce` of
/// the partition `incarnation`: the manifest `entries`, with nothing committed.
fn offered_descriptor(
    namespace: IggyNamespace,
    nonce: u128,
    incarnation: u64,
    entries: &[StateArtifact],
) -> Message<StateTransferTargetHeader> {
    let manifest = consensus::encode_state_manifest(entries);
    let size = size_of::<StateTransferTargetHeader>() + manifest.len();
    let mut descriptor = Message::<StateTransferTargetHeader>::new(size);
    descriptor.as_mut_slice()[size_of::<StateTransferTargetHeader>()..].copy_from_slice(&manifest);
    descriptor.transmute_header(|_, header: &mut StateTransferTargetHeader| {
        header.command = Command::StateTransferTarget;
        header.size = u32::try_from(size).unwrap();
        header.cluster = 1;
        header.replica = REPAIR_PRIMARY;
        header.view = REPAIR_VIEW;
        header.group = namespace.inner();
        header.partition_incarnation = incarnation;
        header.nonce = nonce;
        header.commit_max = 0;
        header.commit_op = 0;
        header.available = 1;
        header.seal();
    })
}

/// The chunk of `REPAIR_PRIMARY` that carries the whole `payload` of the
/// artifact `artifact` of an offer, for the session `nonce` of the partition
/// `incarnation`.
fn whole_artifact_chunk(
    namespace: IggyNamespace,
    nonce: u128,
    incarnation: u64,
    artifact: u32,
    payload: &[u8],
) -> Message<StateChunkHeader> {
    let size = size_of::<StateChunkHeader>() + payload.len();
    let mut chunk = Message::<StateChunkHeader>::new(size);
    chunk.as_mut_slice()[size_of::<StateChunkHeader>()..].copy_from_slice(payload);
    chunk.transmute_header(|_, header: &mut StateChunkHeader| {
        header.command = Command::StateChunk;
        header.size = u32::try_from(size).unwrap();
        header.cluster = 1;
        header.replica = REPAIR_PRIMARY;
        header.group = namespace.inner();
        header.partition_incarnation = incarnation;
        header.nonce = nonce;
        header.artifact = artifact;
        header.seal();
    })
}

/// The chain of the serving replica: one sealed record for the segment of
/// `segment` bytes, sealed with the hashes of those bytes. Returned with the
/// hashes the record holds.
async fn chain_sealing(
    namespace: IggyNamespace,
    incarnation: u64,
    segment: &[u8],
) -> (
    partitions::segment_chain::Chain,
    partitions::segment_chain::SegmentHashes,
) {
    use partitions::segment_chain::{
        Chain, ChainRecord, HEADER_SIZE, HashSource, RECORD_SIZE, SegmentRecord, hash_segment_file,
        object_prefix,
    };
    use server_common::disk_io::DiskIo;
    let directory = tempfile::tempdir().unwrap();
    let log_path = directory.path().join("sealed.log");
    std::fs::write(&log_path, segment).unwrap();
    let size = u64::try_from(segment.len()).unwrap();
    let hashes = hash_segment_file(log_path.to_str().unwrap(), size, DiskIo::Buffered)
        .await
        .unwrap();
    let sealed = Segment {
        size: IggyByteSize::from(size),
        ..Segment::default()
    };
    let chain = Chain {
        prefix: object_prefix(namespace, incarnation),
        records: vec![ChainRecord::Sealed(SegmentRecord::new(
            &sealed,
            incarnation,
            hashes,
            HashSource::CommitPath,
        ))],
        valid_len: u64::try_from(HEADER_SIZE + RECORD_SIZE).unwrap(),
        torn_tail: false,
    };
    (chain, hashes)
}
