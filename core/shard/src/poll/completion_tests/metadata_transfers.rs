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
#[allow(clippy::too_many_lines)]
async fn given_metadata_transfer_when_target_is_unavailable_should_retry_only_unaccepted_transient()
{
    const GENERATION: u64 = 37;
    const PEER: u8 = 0;
    const RETRY_TICKS: u32 = 2;
    const SNAPSHOT_BYTES: &[u8] = b"snapshot contents";
    for (target_accepted, transient) in [(false, true), (false, false), (true, true)] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
            captured.borrow_mut().push((peer, frame));
            Ok(())
        }));
        crate::test_support::connect_replica_on(&bus, PEER, 1);
        let dir = tempfile::tempdir().unwrap();
        let journal = PrepareJournal::open(&dir.path().join("metadata.wal"), 0)
            .await
            .unwrap();
        let consensus = VsrConsensus::new(
            1,
            1,
            3,
            server_common::sharding::METADATA_GROUP,
            bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        consensus.advance_commit_max(GENERATION);
        let metadata = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            PollTestMetadata::default(),
            None,
        );
        let (owner, _sender) = owner_with_metadata_plane(
            &bus,
            partitions_config(),
            IggyNamespace::new(0, 0, 0),
            metadata,
        );
        owner.set_repair_retry_ticks(RETRY_TICKS);
        let consensus = owner.plane.metadata().consensus.as_ref().unwrap();
        consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
        owner.arm_metadata_transfer(consensus, PEER).await;
        let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
        assert_eq!(sent.borrow().len(), 1);
        sent.borrow_mut().clear();
        let descriptor = metadata_descriptor(
            nonce,
            GENERATION,
            &[
                StateArtifact::for_bytes(
                    artifact_kind::METADATA_SNAPSHOT,
                    GENERATION,
                    SNAPSHOT_BYTES,
                ),
                StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, GENERATION, b"client table"),
            ],
        );
        if target_accepted {
            owner.on_state_transfer_target(&descriptor).await;
            assert_eq!(
                consensus.state_transfer_stage(),
                StateTransferStage::Fetching
            );
            assert!(
                owner
                    .metadata_transfer
                    .borrow()
                    .as_ref()
                    .unwrap()
                    .target_accepted
            );
            assert_eq!(sent.borrow().len(), 1);
            sent.borrow_mut().clear();
        }
        let unavailable =
            Message::<StateTransferTargetHeader>::new(size_of::<StateTransferTargetHeader>())
                .transmute_header(|_, header: &mut StateTransferTargetHeader| {
                    header.command = Command::StateTransferTarget;
                    header.cluster = 1;
                    header.replica = PEER;
                    header.group = server_common::sharding::METADATA_GROUP;
                    header.nonce = nonce;
                    header.size = u32::try_from(size_of::<StateTransferTargetHeader>()).unwrap();
                    header.unavailable_transient = u8::from(transient);
                    header.seal();
                });

        if transient && !target_accepted {
            // One stall round short of the budget. A busy reply is no progress,
            // so it must not refill this: the next stall round still spends it.
            let charged = STATE_TRANSFER_MAX_STALL_RETRIES - 1;
            owner.metadata_transfer_attempts.set(charged);
            for _ in 0..=STATE_TRANSFER_MAX_STALL_RETRIES {
                owner
                    .metadata_transfer
                    .borrow_mut()
                    .as_mut()
                    .unwrap()
                    .idle_ticks = RETRY_TICKS - 1;

                owner.on_state_transfer_target(&unavailable).await;

                let transfer = owner.metadata_transfer.borrow();
                let session = transfer
                    .as_ref()
                    .expect("checkpoint contention preserves the session");
                assert_eq!(session.nonce, nonce);
                assert_eq!(session.peer, PEER);
                assert_eq!(session.idle_ticks, 0);
                assert!(!session.target_accepted);
                assert!(session.artifacts.is_empty());
                assert_eq!(owner.metadata_transfer_attempts.get(), charged);
                assert_eq!(
                    consensus.state_transfer_stage(),
                    StateTransferStage::AwaitingTarget
                );
                assert!(owner.metadata_repair.borrow().is_none());
                assert!(
                    sent.borrow().is_empty(),
                    "a busy reply must not trigger another request"
                );
            }
            owner.tick_metadata().await;
            assert!(
                sent.borrow().is_empty(),
                "descriptor retry waits for the configured interval"
            );
            owner.tick_metadata().await;
            assert_eq!(sent.borrow().len(), 1);
            let (peer, frame) = sent.borrow_mut().pop().unwrap();
            let request = Message::<RequestStateTransferHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            assert_eq!(peer, PEER);
            assert_eq!(request.header().command, Command::RequestStateTransfer);
            assert_eq!(request.header().nonce, nonce);
            assert_eq!(
                owner.metadata_transfer_attempts.get(),
                STATE_TRANSFER_MAX_STALL_RETRIES
            );

            owner.on_state_transfer_target(&descriptor).await;

            assert_eq!(
                consensus.state_transfer_stage(),
                StateTransferStage::Fetching
            );
            let transfer = owner.metadata_transfer.borrow();
            let session = transfer.as_ref().unwrap();
            assert_eq!(session.nonce, nonce);
            assert!(session.target_accepted);
            assert_eq!(session.generation, GENERATION);
            assert_eq!(session.artifacts.len(), 2);
            assert_eq!(sent.borrow().len(), 1);
            let (peer, frame) = sent.borrow_mut().pop().unwrap();
            let request = Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            assert_eq!(peer, PEER);
            assert_eq!(request.header().command, Command::RequestStateChunk);
            assert_eq!(request.header().nonce, nonce);
            assert_eq!(request.header().artifact, 0);
            assert_eq!(request.header().offset, 0);
            assert_eq!(request.header().len as usize, SNAPSHOT_BYTES.len());
        } else {
            owner.on_state_transfer_target(&unavailable).await;

            assert!(
                owner.metadata_transfer.borrow().is_none(),
                "accepted={target_accepted}, transient={transient}"
            );
            assert_eq!(consensus.state_transfer_stage(), StateTransferStage::Idle);
            let repair = owner.metadata_repair.borrow();
            let repair = repair
                .as_ref()
                .expect("unavailable history falls back to journal repair");
            assert_eq!(repair.peer, PEER);
            assert_eq!((repair.from_op, repair.to_op), (1, GENERATION));
            assert_eq!(sent.borrow().len(), 1);
            let (peer, frame) = sent.borrow_mut().pop().unwrap();
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            assert_eq!(peer, PEER);
            assert_eq!(request.header().command, Command::RequestPrepares);
            assert_eq!(request.header().nonce, repair.nonce);
            assert_eq!(
                (request.header().from_op, request.header().to_op),
                (1, GENERATION)
            );
        }
    }
}

/// The install of an accepted descriptor waits for `checkpoint_lock` on the
/// shard-0 pump, and a job that started before the transfer armed holds that
/// lock until its superblock write.
#[compio::test]
#[allow(clippy::too_many_lines)]
async fn given_a_parked_checkpoint_job_when_a_descriptor_arrives_should_defer_it_until_the_job_ends()
 {
    const JOURNAL_SLOTS: usize = 256;
    /// A checkpoint job starts once half the journal slots committed.
    const CHECKPOINT_OP: u64 = JOURNAL_SLOTS as u64 / 2;
    /// The op of the peer's snapshot, above this replica's commit point.
    const GENERATION: u64 = CHECKPOINT_OP + 37;
    const PEER: u8 = 0;
    const RETRY_TICKS: u32 = 2;
    const SNAPSHOT_BYTES: &[u8] = b"snapshot contents";
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        captured.borrow_mut().push((peer, frame));
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, PEER, 1);
    let dir = tempfile::tempdir().unwrap();
    let metadata_dir = dir.path().join(METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal =
        PrepareJournal::open_with_slots(&metadata_dir.join("metadata.wal"), 0, JOURNAL_SLOTS)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        Some(dir.path().to_path_buf()),
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    owner.set_repair_retry_ticks(RETRY_TICKS);
    let metadata = owner.plane.metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref().unwrap();
    // The spawner keeps each job and does not run it, so the job holds its
    // lease of `checkpoint_lock`.
    let parked_jobs = Rc::new(RefCell::new(Vec::new()));
    let parked = Rc::clone(&parked_jobs);
    metadata.set_checkpoint_spawner(Some(Rc::new(move |job| parked.borrow_mut().push(job))));
    let retry_capacity = metadata.client_table_capacity();
    for op in 1..=CHECKPOINT_OP {
        journal
            .append(denied_register_prepare(op, retry_capacity))
            .await
            .unwrap();
    }
    consensus.advance_commit_max(CHECKPOINT_OP);
    let mut walk_stop = metadata.commit_journal().await;
    while walk_stop == CommitWalkStop::WalkCap {
        walk_stop = metadata.commit_journal().await;
    }
    assert_eq!(walk_stop, CommitWalkStop::CaughtUp);
    assert_eq!(
        parked_jobs.borrow().len(),
        1,
        "half the journal committed starts one job"
    );
    assert!(
        metadata.checkpoint_running(),
        "the parked job holds its lease"
    );

    consensus.advance_commit_max(GENERATION);
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, PEER).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    assert_eq!(sent.borrow().len(), 1);
    sent.borrow_mut().clear();
    let descriptor = metadata_descriptor(
        nonce,
        GENERATION,
        &[
            StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, GENERATION, SNAPSHOT_BYTES),
            StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, GENERATION, b"client table"),
        ],
    );
    // One stall round short of the budget. A deferred descriptor is no
    // progress, so it must not refill this.
    let charged = STATE_TRANSFER_MAX_STALL_RETRIES - 1;
    owner.metadata_transfer_attempts.set(charged);
    owner
        .metadata_transfer
        .borrow_mut()
        .as_mut()
        .unwrap()
        .idle_ticks = RETRY_TICKS - 1;

    owner.on_state_transfer_target(&descriptor).await;

    {
        let transfer = owner.metadata_transfer.borrow();
        let session = transfer
            .as_ref()
            .expect("a running checkpoint preserves the session");
        assert_eq!(session.nonce, nonce);
        assert!(
            !session.target_accepted,
            "no descriptor is accepted while a checkpoint runs"
        );
        assert!(session.artifacts.is_empty());
        assert_eq!(session.idle_ticks, 0);
    }
    assert_eq!(owner.metadata_transfer_attempts.get(), charged);
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    assert!(
        sent.borrow().is_empty(),
        "no chunk is requested while a checkpoint runs"
    );

    let job = parked_jobs.borrow_mut().pop().unwrap();
    metadata.run_checkpoint_job(job).await;
    assert_eq!(
        journal.snapshot_op(),
        CHECKPOINT_OP - 1,
        "the job wrote its checkpoint and trimmed the journal to it"
    );
    for _ in 0..RETRY_TICKS {
        owner.tick_metadata().await;
    }
    assert_eq!(sent.borrow().len(), 1);
    let (peer, frame) = sent.borrow_mut().pop().unwrap();
    let request =
        Message::<RequestStateTransferHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
            .unwrap();
    assert_eq!(peer, PEER);
    assert_eq!(request.header().command, Command::RequestStateTransfer);
    assert_eq!(request.header().nonce, nonce);

    owner.on_state_transfer_target(&descriptor).await;

    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::Fetching
    );
    {
        let transfer = owner.metadata_transfer.borrow();
        let session = transfer.as_ref().unwrap();
        assert_eq!(session.nonce, nonce);
        assert!(session.target_accepted);
        assert_eq!(session.generation, GENERATION);
    }
    assert_eq!(sent.borrow().len(), 1);
    let (peer, frame) = sent.borrow_mut().pop().unwrap();
    let request =
        Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
            .unwrap();
    assert_eq!(peer, PEER);
    assert_eq!(request.header().command, Command::RequestStateChunk);
    assert_eq!(request.header().nonce, nonce);
}

/// A backup of a three-replica metadata group on shard 0, and the chained
/// prepares that its primary sends. `sent` holds what the backup sends.
struct MetadataBackup {
    owner: CompletionTestShard,
    inbox: TaggedSender,
    sent: SentFrames,
    prepares: Vec<Message<PrepareHeader>>,
    _directory: tempfile::TempDir,
}

impl MetadataBackup {
    const PRIMARY: u8 = 0;

    #[allow(clippy::future_not_send)]
    async fn with_prepares(count: u64) -> Self {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = SentFrames::default();
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
            captured.borrow_mut().push((peer, frame));
            Ok(())
        }));
        crate::test_support::connect_replica_on(&bus, Self::PRIMARY, 1);
        let directory = tempfile::tempdir().unwrap();
        let journal = PrepareJournal::open(&directory.path().join("metadata.wal"), 0)
            .await
            .unwrap();
        let consensus = VsrConsensus::new(
            1,
            1,
            3,
            server_common::sharding::METADATA_GROUP,
            bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            PollTestMetadata::default(),
            None,
        );
        let (owner, inbox) = owner_with_metadata_plane(
            &bus,
            partitions_config(),
            IggyNamespace::new(0, 0, 0),
            metadata,
        );
        let retry_capacity = owner.plane.metadata().client_table_capacity();
        let mut prepares: Vec<Message<PrepareHeader>> = Vec::new();
        for op in 1..=count {
            let prepare = denied_register_prepare(op, retry_capacity);
            let prepare = match prepares.last().map(|last| last.header().checksum) {
                Some(parent) => seal_prepare_capacity(
                    prepare.transmute_header(|old, header: &mut PrepareHeader| {
                        *header = old;
                        header.parent = parent;
                    }),
                    retry_capacity,
                ),
                None => prepare,
            };
            prepares.push(prepare);
        }
        Self {
            owner,
            inbox,
            sent,
            prepares,
            _directory: directory,
        }
    }

    /// The ops that the backup acked to its primary, in the order of the acks.
    fn acked_ops(&self) -> Vec<u64> {
        self.sent
            .borrow()
            .iter()
            .filter(|(peer, _)| *peer == Self::PRIMARY)
            .filter_map(|(_, frame)| {
                Message::<PrepareOkHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).ok()
            })
            .filter(|ack| ack.header().command == Command::PrepareOk)
            .map(|ack| ack.header().op)
            .collect()
    }
}

/// A checkpoint job holds the metadata journal gate while it rewrites the
/// WAL. A prepare that waited for the gate on the pump stopped the ticks of
/// every partition group of shard 0, and their heartbeats with them.
#[compio::test]
async fn given_a_pending_wal_trim_when_metadata_prepares_arrive_should_keep_them_off_the_pump_until_it_ends()
 {
    let mut backup = MetadataBackup::with_prepares(3).await;
    let after_trim = backup.prepares.pop().unwrap();
    let prepares = std::mem::take(&mut backup.prepares);
    let owner = &backup.owner;
    let metadata = owner.plane.metadata();
    let journal = metadata.journal.as_ref().unwrap();

    // As a checkpoint job: it announces its trim, then takes the gate.
    let trim = metadata.announce_checkpoint_trim();
    let rewrite = metadata.hold_journal_writes().await;
    for prepare in prepares {
        futures::FutureExt::now_or_never(owner.on_message(MessageBag::Prepare(prepare)))
            .expect("a prepare must not wait for the WAL trim on the pump");
    }
    // The primary and the other backup are a quorum, so the commit point
    // passes the kept prepares while the trim is pending.
    let committed = primary_commit(
        IggyNamespace::from_raw(server_common::sharding::METADATA_GROUP),
        MetadataBackup::PRIMARY,
        0,
        2,
    );
    futures::FutureExt::now_or_never(owner.on_message(MessageBag::Commit(committed)))
        .expect("a commit heartbeat must not wait for the WAL trim on the pump");
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    for _ in 0..=REPAIR_GAP_DEBOUNCE_TICKS_MIN {
        owner.tick_metadata().await;
    }
    assert!(
        owner.pop_gated_metadata_frame().is_none(),
        "no prepare reaches the plane while the trim is pending"
    );
    assert_eq!(journal.last_op(), None);
    assert_eq!(
        drain_prepare_requests(&backup.sent),
        [],
        "a kept prepare is not missing, and its repair would be kept too"
    );

    drop(rewrite);
    drop(trim);
    owner.on_message(MessageBag::Prepare(after_trim)).await;
    assert_eq!(
        journal.last_op(),
        None,
        "a prepare that arrives behind kept ones waits behind them"
    );
    while let Some(frame) = owner.pop_gated_metadata_frame() {
        owner.deliver_message(frame, None).await;
    }
    owner.tick_metadata().await;

    assert_eq!(journal.last_op(), Some(3));
    assert_eq!(
        metadata.consensus.as_ref().unwrap().commit_min(),
        2,
        "the kept prepares commit without a repair"
    );
    assert_eq!(
        backup.acked_ops(),
        [1, 2, 3],
        "the kept prepares reach the journal in order"
    );
    assert_eq!(drain_prepare_requests(&backup.sent), []);
}

/// A WAL trim can leave many kept prepares. Handed back ahead of the inbox,
/// they made each frame that arrived meanwhile wait for all of them, the
/// replies to the heartbeats of this replica included. One per frame is too
/// few: a prepare that arrives behind kept ones is kept too, so the queue
/// would not get shorter under a stream of prepares.
#[compio::test]
async fn given_kept_metadata_prepares_when_inbox_frames_arrive_should_hand_back_two_prepares_per_frame()
 {
    const KEPT: u64 = 3;
    let mut backup = MetadataBackup::with_prepares(KEPT).await;
    let prepares = std::mem::take(&mut backup.prepares);
    let owner = &backup.owner;
    let trim = owner.plane.metadata().announce_checkpoint_trim();
    for prepare in prepares {
        futures::FutureExt::now_or_never(owner.on_message(MessageBag::Prepare(prepare)))
            .expect("a prepare must not wait for the WAL trim on the pump");
    }
    drop(trim);
    // A read of a partition that no shard knows: the pump answers it at once.
    let read_unknown_partition = || {
        let (reply, replies) = channel(1);
        backup
            .inbox
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionRead {
                namespace: IggyNamespace::new(9, 9, 9),
                read: PartitionRead::Primary,
                reply,
                hold: None,
            }))
            .unwrap();
        replies
    };
    let first = read_unknown_partition();
    let second = read_unknown_partition();

    let (_stop_sender, stop_receiver) = channel(1);
    let pump = futures::FutureExt::fuse(
        owner.run_message_pump(stop_receiver, Arc::new(AtomicBool::new(false))),
    );
    let answered = futures::FutureExt::fuse(async {
        first.recv().await.unwrap();
        let acked_at_first = backup.acked_ops();
        second.recv().await.unwrap();
        (acked_at_first, backup.acked_ops())
    });
    futures::pin_mut!(pump, answered);
    let (acked_at_first, acked_at_second) = futures::select_biased! {
        _ = pump => panic!("the pump stopped"),
        acked = answered => acked,
    };

    assert_eq!(
        acked_at_first, [0_u64; 0],
        "the first frame runs before any kept prepare"
    );
    assert_eq!(
        acked_at_second,
        [1, 2],
        "two kept prepares run between two frames, and no more"
    );
}

/// The arm that hands kept prepares back while the inbox is quiet ranks above
/// the reply lane. Without a turn for that lane, a client reply that another
/// shard forwarded waited for every kept prepare.
#[compio::test]
async fn given_kept_metadata_prepares_when_a_reply_lane_frame_arrives_should_serve_it_after_one_prepare()
 {
    const KEPT: u64 = 3;
    let mut backup = MetadataBackup::with_prepares(KEPT).await;
    let prepares = std::mem::take(&mut backup.prepares);
    let owner = &backup.owner;
    let trim = owner.plane.metadata().announce_checkpoint_trim();
    for prepare in prepares {
        futures::FutureExt::now_or_never(owner.on_message(MessageBag::Prepare(prepare)))
            .expect("a prepare must not wait for the WAL trim on the pump");
    }
    drop(trim);
    // A read of a partition that no shard knows: the pump answers it at once.
    let (reply, replies) = channel(1);
    backup
        .inbox
        .reply_sender()
        .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionRead {
            namespace: IggyNamespace::new(9, 9, 9),
            read: PartitionRead::Primary,
            reply,
            hold: None,
        }))
        .unwrap();

    let (_stop_sender, stop_receiver) = channel(1);
    let pump = futures::FutureExt::fuse(
        owner.run_message_pump(stop_receiver, Arc::new(AtomicBool::new(false))),
    );
    let answered = futures::FutureExt::fuse(async {
        replies.recv().await.unwrap();
        backup.acked_ops()
    });
    futures::pin_mut!(pump, answered);
    let acked_at_reply = futures::select_biased! {
        _ = pump => panic!("the pump stopped"),
        acked = answered => acked,
    };

    assert_eq!(
        acked_at_reply,
        [1],
        "the reply lane gets its turn after one kept prepare"
    );
}

/// A kept frame holds its whole buffer, which the allocator sizes in steps
/// of `MESSAGE_ALIGN`. Charged by their wire size, small kept frames held
/// many times the budget.
#[compio::test]
async fn given_kept_metadata_frames_when_their_buffers_fill_the_budget_should_drop_the_next_frame()
{
    let mut backup = MetadataBackup::with_prepares(1).await;
    let prepare = backup.prepares.pop().unwrap();
    let owner = &backup.owner;
    let within_budget =
        crate::MAX_PARKED_BYTES / prepare.as_slice().len().next_multiple_of(MESSAGE_ALIGN);
    let overflow_drops = || {
        owner.metrics.frame_drop_count(
            crate::metrics::frame_drop_variant::CONSENSUS,
            crate::metrics::frame_drop_reason::PARK_OVERFLOW,
        )
    };

    let _trim = owner.plane.metadata().announce_checkpoint_trim();
    for _ in 0..within_budget {
        futures::FutureExt::now_or_never(
            owner.on_message(MessageBag::Prepare(prepare.deep_copy())),
        )
        .expect("a prepare must not wait for the WAL trim on the pump");
    }
    assert_eq!(overflow_drops(), 0);
    futures::FutureExt::now_or_never(owner.on_message(MessageBag::Prepare(prepare)))
        .expect("a prepare must not wait for the WAL trim on the pump");
    assert_eq!(overflow_drops(), 1);
}

#[compio::test]
async fn given_accepted_descriptor_when_install_fails_should_exhaust_its_generation() {
    const GENERATION: u64 = 37;
    const UNKNOWN_ARTIFACT_KIND: u8 = u8::MAX;
    let bus = Rc::new(IggyMessageBus::new(0));
    let dir = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        None,
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    let consensus = owner.plane.metadata().consensus.as_ref().unwrap();
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, 0).await;
    for attempt in 1..=STATE_TRANSFER_MAX_DECODE_RETRIES + 1 {
        let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
        let target = invalid_metadata_descriptor(nonce, GENERATION, UNKNOWN_ARTIFACT_KIND);

        owner.on_state_transfer_target(&target).await;

        assert_eq!(
            owner.metadata_transfer_decode_failures.get(),
            Some((GENERATION, attempt)),
            "install failure must charge the accepted snapshot even before scanning its artifact"
        );
    }
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, 0).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    owner
        .on_state_transfer_target(&invalid_metadata_descriptor(
            nonce,
            GENERATION,
            UNKNOWN_ARTIFACT_KIND,
        ))
        .await;
    assert!(
        !owner
            .metadata_transfer
            .borrow()
            .as_ref()
            .unwrap()
            .target_accepted,
        "an exhausted generation must be refused before allocating artifact buffers"
    );
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );

    owner
        .on_state_transfer_target(&invalid_metadata_descriptor(
            nonce,
            GENERATION + 1,
            UNKNOWN_ARTIFACT_KIND,
        ))
        .await;
    assert_eq!(
        owner.metadata_transfer_decode_failures.get(),
        Some((GENERATION + 1, 1)),
        "a new checkpoint generation starts a fresh decode budget"
    );
}

/// A peer can pair its snapshot with a commit op that is still behind it. The
/// install refused such an offer after the whole fetch and charged the
/// generation, so the offers of the same generation that followed once the
/// commit op caught up were refused too.
#[compio::test]
async fn given_a_descriptor_whose_commit_trails_its_snapshot_when_it_arrives_should_refuse_it_without_charging_the_generation()
 {
    const GENERATION: u64 = 37;
    let bus = Rc::new(IggyMessageBus::new(0));
    let dir = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        None,
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    let consensus = owner.plane.metadata().consensus.as_ref().unwrap();
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, 0).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    let descriptor = || {
        metadata_descriptor(
            nonce,
            GENERATION,
            &[
                StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, GENERATION, b"snapshot"),
                StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, GENERATION, b"client table"),
            ],
        )
    };
    let trailing = descriptor().transmute_header(|old, header: &mut StateTransferTargetHeader| {
        *header = old;
        header.commit_op = GENERATION - 1;
        header.seal();
    });

    owner.on_state_transfer_target(&trailing).await;

    assert!(
        !owner
            .metadata_transfer
            .borrow()
            .as_ref()
            .unwrap()
            .target_accepted,
        "the descriptor must be refused before the fetch"
    );
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    assert_eq!(owner.metadata_transfer_decode_failures.get(), None);

    owner.on_state_transfer_target(&descriptor()).await;

    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::Fetching,
        "a coherent descriptor of the same generation must still be accepted"
    );
}

/// The checksums match and the client table decodes, so only the install can
/// refuse this transfer: an empty snapshot does not decode.
#[compio::test]
#[allow(clippy::too_many_lines)]
async fn given_a_fetched_snapshot_when_its_install_keeps_failing_should_refuse_its_generation() {
    const GENERATION: u64 = 37;
    const PEER: u8 = 0;
    /// The empty snapshot ahead of the client table needs no chunk.
    const TABLE_ARTIFACT: u32 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        captured.borrow_mut().push((peer, frame));
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, PEER, 1);
    let dir = tempfile::tempdir().unwrap();
    let journal = PrepareJournal::open(&dir.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        None,
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    let consensus = owner.plane.metadata().consensus.as_ref().unwrap();
    let table = ClientTable::new(1).encode();
    let descriptor = |nonce: u128, generation: u64| {
        metadata_descriptor(
            nonce,
            generation,
            &[
                StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, generation, &[]),
                StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, generation, &table),
            ],
        )
    };
    let table_chunk = |nonce: u128| metadata_state_chunk(nonce, PEER, TABLE_ARTIFACT, &table);

    for attempt in 1..=STATE_TRANSFER_MAX_DECODE_RETRIES + 1 {
        consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
        owner.arm_metadata_transfer(consensus, PEER).await;
        let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
        owner
            .on_state_transfer_target(&descriptor(nonce, GENERATION))
            .await;

        owner.on_state_chunk(&table_chunk(nonce)).await;

        assert_eq!(
            consensus.state_transfer_stage(),
            StateTransferStage::Idle,
            "a failed install falls back to journal repair"
        );
        assert!(owner.metadata_transfer.borrow().is_none());
        assert_eq!(
            owner.metadata_transfer_decode_failures.get(),
            Some((GENERATION, attempt)),
            "a failed install must charge the generation of its snapshot"
        );
    }

    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, PEER).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    sent.borrow_mut().clear();
    let target_accepted = || {
        owner
            .metadata_transfer
            .borrow()
            .as_ref()
            .unwrap()
            .target_accepted
    };

    owner
        .on_state_transfer_target(&descriptor(nonce, GENERATION))
        .await;

    assert!(
        !target_accepted(),
        "a generation that never installs must not be fetched again"
    );
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    assert!(
        sent.borrow().is_empty(),
        "a refused generation starts no fetch"
    );

    owner
        .on_state_transfer_target(&descriptor(nonce, GENERATION + 1))
        .await;

    assert!(target_accepted(), "a new generation starts a fresh budget");
    assert_eq!(sent.borrow().len(), 1);
    let (_, frame) = sent.borrow_mut().pop().unwrap();
    let request =
        Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
            .unwrap();
    assert_eq!(request.header().command, Command::RequestStateChunk);
}

/// The install refuses a buffer that is not the file at its position in the
/// list of the snapshot. So it succeeds only if the buffers reach it in
/// manifest order.
#[compio::test]
#[allow(clippy::too_many_lines)]
async fn given_a_manifest_with_stream_segments_when_its_last_chunk_arrives_should_install_the_segments_in_manifest_order()
 {
    const GENERATION: u64 = 37;
    const PEER: u8 = 0;
    /// The ids of the segment files in the snapshot of the peer. An id is
    /// the frontier of its artifact and no op, so one is far above the
    /// generation.
    const PEER_SEGMENT_IDS: [u64; 2] = [5, 1 << 40];
    /// The streams that the two segments remove, so their payloads differ.
    const REMOVED_STREAMS: [u8; 2] = [1, 2];
    /// The trailer of a snapshot file: a magic and the checksum of the payload.
    const SNAPSHOT_TRAILER_LEN: usize = size_of::<u32>() + size_of::<u128>();
    const SEGMENT_FILE_PREFIX: &str = "streams-";
    let bus = Rc::new(IggyMessageBus::new(0));
    crate::test_support::connect_replica_on(&bus, PEER, 1);
    let dir = tempfile::tempdir().unwrap();
    let metadata_dir = dir.path().join(METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open(&metadata_dir.join("metadata.wal"), 0)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        Some(dir.path().to_path_buf()),
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    let metadata = owner.plane.metadata();
    let consensus = metadata.consensus.as_ref().unwrap();

    let payloads = REMOVED_STREAMS.map(removed_stream_segment);
    let table = ClientTable::new(metadata.client_table_capacity());
    let mut snapshot = MetadataSnapshot::new(GENERATION);
    PollTestMetadata::default()
        .fill_snapshot(&mut snapshot)
        .unwrap();
    snapshot.client_table = Some(table.to_snapshot());
    snapshot.streams.as_mut().unwrap().segments = PEER_SEGMENT_IDS
        .iter()
        .zip(&payloads)
        .map(|(&id, payload)| StreamSegmentRef {
            id,
            run: id,
            len: (payload.len() + SNAPSHOT_TRAILER_LEN) as u64,
            checksum: checkpoint_checksum(payload),
        })
        .collect();
    let snapshot = snapshot.encode().unwrap();
    let table = table.encode();
    let artifacts: [(u8, u64, &[u8]); 4] = [
        (artifact_kind::METADATA_SNAPSHOT, GENERATION, &snapshot),
        (artifact_kind::CLIENT_TABLE, GENERATION, &table),
        (
            artifact_kind::METADATA_STREAM_SEGMENT,
            PEER_SEGMENT_IDS[0],
            &payloads[0],
        ),
        (
            artifact_kind::METADATA_STREAM_SEGMENT,
            PEER_SEGMENT_IDS[1],
            &payloads[1],
        ),
    ];
    let manifest =
        artifacts.map(|(kind, frontier, bytes)| StateArtifact::for_bytes(kind, frontier, bytes));
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, PEER).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    owner
        .on_state_transfer_target(&metadata_descriptor(nonce, GENERATION, &manifest))
        .await;
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::Fetching
    );

    for (index, (_, _, bytes)) in artifacts.iter().enumerate() {
        let chunk = metadata_state_chunk(nonce, PEER, u32::try_from(index).unwrap(), bytes);
        owner.on_state_chunk(&chunk).await;
    }

    assert_eq!(consensus.state_transfer_stage(), StateTransferStage::Idle);
    assert_eq!(
        consensus.commit_min(),
        GENERATION,
        "the install must restore the snapshot"
    );
    assert_eq!(owner.metadata_transfer_decode_failures.get(), None);
    let root = metadata.coordinator.as_ref().unwrap().snapshot_path();
    let (installed, _) = IggySnapshot::load(&root).unwrap();
    assert_eq!(installed.segments().len(), payloads.len());
    let mut segment_files: Vec<_> = std::fs::read_dir(&metadata_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(SEGMENT_FILE_PREFIX))
        })
        .collect();
    // The name holds the id, and the install takes the ids in list order.
    segment_files.sort();
    assert_eq!(segment_files.len(), payloads.len());
    for (path, payload) in segment_files.iter().zip(&payloads) {
        let file = std::fs::read(path).unwrap();
        assert_eq!(file.len(), payload.len() + SNAPSHOT_TRAILER_LEN);
        assert!(
            file.starts_with(payload),
            "{} holds the payload of another artifact",
            path.display()
        );
    }
}

/// The install would refuse this tail after the whole fetch, so the
/// descriptor is refused first.
#[compio::test]
async fn given_a_descriptor_when_its_tail_exceeds_the_journal_slots_should_request_no_chunk() {
    const JOURNAL_SLOTS: usize = 4;
    const GENERATION: u64 = 37;
    const PEER: u8 = 0;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        captured.borrow_mut().push((peer, frame));
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, PEER, 1);
    let dir = tempfile::tempdir().unwrap();
    let journal =
        PrepareJournal::open_with_slots(&dir.path().join("metadata.wal"), 0, JOURNAL_SLOTS)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        None,
        PollTestMetadata::default(),
        None,
    );
    let (owner, _sender) = owner_with_metadata_plane(
        &bus,
        partitions_config(),
        IggyNamespace::new(0, 0, 0),
        metadata,
    );
    let consensus = owner.plane.metadata().consensus.as_ref().unwrap();
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    owner.arm_metadata_transfer(consensus, PEER).await;
    let nonce = owner.metadata_transfer.borrow().as_ref().unwrap().nonce;
    sent.borrow_mut().clear();
    // The peer committed up to the frontier of its table.
    let descriptor = |tail: u64| {
        metadata_descriptor(
            nonce,
            GENERATION,
            &[
                StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, GENERATION, b"snapshot"),
                StateArtifact::for_bytes(
                    artifact_kind::CLIENT_TABLE,
                    GENERATION + tail,
                    b"client table",
                ),
            ],
        )
        .transmute_header(|old, header: &mut StateTransferTargetHeader| {
            *header = old;
            header.commit_op = GENERATION + tail;
            header.seal();
        })
    };
    let target_accepted = || {
        owner
            .metadata_transfer
            .borrow()
            .as_ref()
            .unwrap()
            .target_accepted
    };

    owner
        .on_state_transfer_target(&descriptor(JOURNAL_SLOTS as u64 + 1))
        .await;

    assert!(
        !target_accepted(),
        "one op more than the journal slots must not be accepted"
    );
    assert_eq!(
        consensus.state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    assert!(sent.borrow().is_empty(), "a refused tail starts no fetch");

    owner
        .on_state_transfer_target(&descriptor(JOURNAL_SLOTS as u64))
        .await;

    assert!(target_accepted(), "one op per journal slot fits");
    assert_eq!(sent.borrow().len(), 1);
    let (_, frame) = sent.borrow_mut().pop().unwrap();
    let request =
        Message::<RequestStateChunkHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
            .unwrap();
    assert_eq!(request.header().command, Command::RequestStateChunk);
}

/// A metadata `Register` at `op` for an account that does not exist. It
/// commits as a denied no-op, so its commit moves only the commit point.
fn denied_register_prepare(op: u64, retry_capacity: usize) -> Message<PrepareHeader> {
    const UNKNOWN_USER: u32 = BOUND_USER + 1;
    let body = RegisterRequest {
        credential: CredentialProof::account(0, 1),
        bind_verifier: [0; BIND_SECRET_BYTES],
    }
    .to_bytes();
    let body_start = size_of::<PrepareHeader>();
    let size = body_start + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    prepare.as_mut_slice()[body_start..].copy_from_slice(&body);
    let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.cluster = 1;
        header.client = OTHER_CLIENT;
        header.user_id = UNKNOWN_USER;
        header.op = op;
        header.operation = Operation::Register;
        header.group = server_common::sharding::METADATA_GROUP;
        header.size = u32::try_from(size).unwrap();
    });
    seal_prepare_capacity(prepare, retry_capacity)
}

fn invalid_metadata_descriptor(
    nonce: u128,
    generation: u64,
    unknown_kind: u8,
) -> Message<StateTransferTargetHeader> {
    metadata_descriptor(
        nonce,
        generation,
        &[
            StateArtifact::for_bytes(unknown_kind, generation, &[]),
            StateArtifact::for_bytes(artifact_kind::METADATA_SNAPSHOT, generation, &[]),
            StateArtifact::for_bytes(artifact_kind::CLIENT_TABLE, generation, &[]),
        ],
    )
}

/// One chunk that holds all the `bytes` of the artifact at `artifact`.
fn metadata_state_chunk(
    nonce: u128,
    peer: u8,
    artifact: u32,
    bytes: &[u8],
) -> Message<StateChunkHeader> {
    let size = size_of::<StateChunkHeader>() + bytes.len();
    let mut chunk = Message::<StateChunkHeader>::new(size);
    chunk.as_mut_slice()[size_of::<StateChunkHeader>()..].copy_from_slice(bytes);
    chunk.transmute_header(|_, header: &mut StateChunkHeader| {
        header.command = Command::StateChunk;
        header.cluster = 1;
        header.replica = peer;
        header.group = server_common::sharding::METADATA_GROUP;
        header.nonce = nonce;
        header.artifact = artifact;
        header.size = u32::try_from(size).unwrap();
        header.seal();
    })
}

/// The payload of a metadata segment file whose one entry removes the stream
/// `stream_id`: no record, the index, then the length of the index.
fn removed_stream_segment(stream_id: u8) -> Vec<u8> {
    /// msgpack: an array of one element.
    const ONE_ENTRY: u8 = 0x91;
    /// msgpack: an array of two elements, the stream id and its record length.
    const ENTRY: u8 = 0x92;
    /// The record length of a removed stream.
    const REMOVED: u8 = 0;
    /// msgpack holds an integer up to this one in one byte.
    const POSITIVE_FIXINT_MAX: u8 = 0x7f;
    assert!(stream_id <= POSITIVE_FIXINT_MAX);
    let index = [ONE_ENTRY, ENTRY, stream_id, REMOVED];
    [index.as_slice(), &(index.len() as u64).to_le_bytes()].concat()
}

fn metadata_descriptor(
    nonce: u128,
    generation: u64,
    artifacts: &[StateArtifact],
) -> Message<StateTransferTargetHeader> {
    let manifest = encode_state_manifest(artifacts);
    let size = size_of::<StateTransferTargetHeader>() + manifest.len();
    let mut message = Message::<StateTransferTargetHeader>::new(size);
    message.as_mut_slice()[size_of::<StateTransferTargetHeader>()..].copy_from_slice(&manifest);
    message.transmute_header(|_, header: &mut StateTransferTargetHeader| {
        header.command = Command::StateTransferTarget;
        header.cluster = 1;
        header.group = server_common::sharding::METADATA_GROUP;
        header.nonce = nonce;
        header.size = u32::try_from(size).unwrap();
        header.available = 1;
        header.commit_op = generation;
        header.seal();
    })
}
