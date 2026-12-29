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
use consensus::{CommitOutcome, PlaneKind, StateTransferStage};
use iggy_binary_protocol::{CommitEntry, HeartbeatState, StartViewHeader};

use crate::PartitionIoStep;

#[compio::test]
async fn given_a_parked_offer_recheck_when_the_local_tail_changes_should_revalidate_after_it_finishes()
 {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let (reached, waiting) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    attach(
        &mut origin,
        Rc::new(CancelledCheckStore {
            store,
            recheck: true,
            reached: RefCell::new(Some(reached)),
            release: RefCell::new(Some(gate)),
        }),
    );
    let config = repair_config();
    assert!(matches!(
        Box::pin(after_store_check(&mut origin, &config)).await,
        Err(PartitionTransferUnavailable::FlushPending)
    ));
    Box::pin(settle_partition_io(&mut origin, &config)).await;
    assert!(matches!(
        Box::pin(origin.state_transfer_offer(&config)).await,
        Err(PartitionTransferUnavailable::StoreCheckPending)
    ));
    compio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap();

    assert!(origin.log.active_segment().size.as_bytes_u64() > 0);
    origin.log.active_segment_mut().size = IggyByteSize::from(0u64);
    for _ in 0..2 {
        assert!(matches!(
            Box::pin(origin.state_transfer_offer(&config)).await,
            Err(PartitionTransferUnavailable::StoreCheckPending)
        ));
    }
    release.send(()).unwrap();
    assert!(matches!(
        Box::pin(after_store_check(&mut origin, &config)).await,
        Err(PartitionTransferUnavailable::SegmentSetChanged)
    ));
}

#[compio::test]
async fn given_a_hole_in_a_later_store_batch_when_offering_should_send_the_entire_local_suffix() {
    const SEALED: u64 = 68;
    let active = SEALED * BATCHES_PER_SEGMENT;
    let missing = active - 2 * BATCHES_PER_SEGMENT;
    let (_directory, origin) = Box::pin(tiered_partition(&segment_records(active + 1), 0)).await;
    let mut origin = Box::new(origin);
    let sealed: Vec<_> = (0..SEALED).map(|slot| slot * BATCHES_PER_SEGMENT).collect();
    confirm(&mut origin, &sealed);
    let stored: Vec<_> = sealed
        .into_iter()
        .filter(|start| *start != missing)
        .collect();
    Box::pin(store_for_eviction(&mut origin, &stored)).await;

    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(
        offered(&offer),
        [missing, missing + BATCHES_PER_SEGMENT, active]
    );
}

async fn receiver_with_wal_prepares(
    root: &Path,
) -> (
    PartitionsConfig,
    Box<IggyPartition<IggyMessageBus>>,
    Vec<PrepareHeader>,
) {
    let (config, mut receiver) = Box::pin(receiver_on_disk(root)).await;
    receiver.runtime_options.messages_required_to_save = Some(100);
    receiver.open_persistence().await.unwrap();
    let mut headers = Vec::new();
    let mut parent = 0;
    for op in 1..=3 {
        let prepare = stamped_segment_prepare(op, parent, op - 1, b"wal-only", op);
        headers.push(*prepare.header());
        parent = prepare.header().checksum;
        let prepare = receiver
            .append_received_send_messages_to_journal(prepare)
            .await
            .unwrap();
        assert!(receiver.submit_prepare_persistence(prepare, Operation::SendMessages));
        receiver.consensus().sequencer().set_sequence(op);
    }
    let wal = receiver.persistence.as_ref().unwrap();
    wal.sync();
    receiver.start_persistence();
    wal.drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    assert_eq!(wal.head(), 3);
    assert_eq!(wal.checkpoint_op(), 0);
    assert_eq!(wal.checksum(3), Some(parent));
    assert_eq!(receiver.log.active_segment().size.as_bytes_u64(), 0);
    (config, receiver, headers)
}

fn adopt_with_missing_head(
    receiver: &IggyPartition<IggyMessageBus>,
    view: u32,
    commit: u64,
    suffix: &[PrepareHeader],
) {
    let last = suffix.last().unwrap();
    let head =
        stamped_segment_prepare(last.op + 1, last.checksum, last.op, b"missing", last.op + 1);
    let mut suffix = suffix.to_vec();
    suffix.push(*head.header());
    adopt_suffix(receiver, view, commit, &suffix);
}

fn adopt_suffix(
    receiver: &IggyPartition<IggyMessageBus>,
    view: u32,
    commit: u64,
    suffix: &[PrepareHeader],
) {
    let consensus = receiver.consensus();
    let headers: Vec<_> = suffix
        .iter()
        .rev()
        // A retransmission can name the same sealed prepare in the newer view.
        .map(|header| PrepareHeader { view, ..*header })
        .collect();
    let start_view = Message::<StartViewHeader>::new(size_of::<StartViewHeader>())
        .transmute_header(|_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = TEST_CLUSTER;
            header.group = consensus.group();
            header.partition_incarnation = receiver.created_revision();
            header.replica = consensus.primary_index(view);
            header.view = view;
            header.op = headers[0].op;
            header.commit = commit;
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
        });
    assert!(
        !consensus
            .try_handle_start_view(
                PlaneKind::Partitions,
                start_view.header(),
                bytemuck::cast_slice(&headers),
                |op| receiver.applied_header(op)
            )
            .unwrap()
            .is_empty()
    );
    assert!(consensus.view_log_unproven());
}

async fn offer_with_sealed_prepares() -> (
    tempfile::TempDir,
    Rc<PartitionStateTransferOffer>,
    Rc<MemoryStore>,
    Vec<Message<PrepareHeader>>,
) {
    let config = repair_config();
    let (directory, mut origin) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let mut prepares = Vec::new();
    let mut parent = 0;
    for op in 1..=ORIGIN_OPS {
        let prepare = stamped_segment_prepare(op, parent, op - 1, b"abcdefgh", op);
        parent = prepare.header().checksum;
        prepares.push(prepare);
    }
    let batch_len = prepares[0].body().len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    origin.runtime_options.segment_size = Some(segment_size);
    origin.log.active_segment_mut().max_size = segment_size;
    origin.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    origin.open_segment_chain(PREFIX).await.unwrap();
    for prepare in &prepares {
        origin
            .append_received_send_messages_to_journal(prepare.clone())
            .await
            .unwrap();
        let op = prepare.header().op;
        origin.consensus().sequencer().set_sequence(op);
        origin.consensus().advance_commit_max(op);
        Box::pin(settle_partition_io(&mut origin, &config)).await;
    }
    confirm(&mut origin, &ORIGIN_SEALED);
    let store = Box::pin(store_sealed(&mut origin, directory.path())).await;
    let floor = origin.sealed_segment_record(2).unwrap().end_offset;
    Box::pin(evict(&mut origin, floor, KEEP_NOTHING)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.commit_op, ORIGIN_OPS);
    (directory, offer, store, prepares)
}

#[compio::test]
async fn given_an_offer_proves_a_resident_batch_without_a_heartbeat_should_recheck_it_after_swap() {
    Box::pin(check_offer_proof_after_swap(OfferTiming::NoHeartbeat)).await;
}

#[compio::test]
async fn given_an_old_view_heartbeat_after_swap_should_not_leave_an_unchecked_remote_overlap() {
    Box::pin(check_offer_proof_after_swap(
        OfferTiming::HeartbeatAfterSwap,
    ))
    .await;
}

#[compio::test]
async fn given_a_new_start_view_overwrites_old_proof_while_fetching_should_check_the_wal_overlap() {
    Box::pin(check_offer_proof_after_swap(
        OfferTiming::AdoptWhileFetching,
    ))
    .await;
}

#[derive(Clone, Copy)]
enum OfferTiming {
    NoHeartbeat,
    HeartbeatAfterSwap,
    AdoptWhileFetching,
}

async fn check_offer_proof_after_swap(timing: OfferTiming) {
    let (_origin_dir, offer, store, prepares) = Box::pin(offer_with_sealed_prepares()).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    receiver.open_persistence().await.unwrap();
    for prepare in &prepares[..3] {
        let journaled = receiver
            .append_received_send_messages_to_journal(prepare.clone())
            .await
            .unwrap();
        assert!(receiver.submit_prepare_persistence(journaled, Operation::SendMessages));
        receiver
            .consensus()
            .sequencer()
            .set_sequence(prepare.header().op);
    }
    let directory = config.get_partition_path(1, 1, 0);
    let superblock = Rc::new(PingPongSuperblock::open(&directory).await.unwrap());
    receiver.set_superblock(superblock, None);
    let announced = if matches!(timing, OfferTiming::NoHeartbeat) {
        7
    } else {
        4
    };
    let headers: Vec<_> = prepares[..announced]
        .iter()
        .map(|prepare| *prepare.header())
        .collect();
    adopt_suffix(&receiver, 1, 2, &headers);
    Box::pin(persist_adopted_view(&mut receiver, &config)).await;
    assert_eq!(receiver.consensus().commit_max(), 2);
    assert_eq!(receiver.offset_frontier(), 0);
    receiver.consensus().begin_state_transfer_await();
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    if matches!(timing, OfferTiming::AdoptWhileFetching) {
        advance_commit_in_view(&receiver, 3);
        let newer = [*prepares[5].header(), *prepares[6].header()];
        adopt_suffix(&receiver, 2, 3, &newer);
        assert!(
            !receiver
                .consensus()
                .adopted_view_vouches_for(prepares[2].header())
        );
        Box::pin(persist_adopted_view(&mut receiver, &config)).await;
    }
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Installing);
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    if matches!(timing, OfferTiming::HeartbeatAfterSwap) {
        let old_history = receiver.poll_history;
        Box::pin(drive_install_until(&mut receiver, &config, |receiver| {
            receiver.poll_history != old_history
        }))
        .await;
        // Swapping has started, but the old journal and commit watermark
        // have not yet been replaced with the offer's cut.
        assert!(receiver.log.journal().inner.holds_op(3));
        assert_eq!(receiver.consensus().commit_max(), 2);
        advance_commit_in_view(&receiver, 3);
    }
    Box::pin(drive_install_until(&mut receiver, &config, |receiver| {
        receiver.persistence.as_ref().unwrap().checkpoint_op() == offer.commit_op
    }))
    .await;
    assert_eq!(
        receiver.persistence.as_ref().unwrap().checkpoint_op(),
        offer.commit_op
    );
    assert!(!receiver.log.journal().inner.holds_op(3));
    lose(&store, 2, SegmentObject::Log).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert!(Path::new(&directory).join(".install-backup").is_dir());
    let disk_io = receiver.disk_io();
    drop(receiver);
    crate::install_backup::recover(Path::new(&directory))
        .await
        .unwrap();
    let (wal, recovered) = crate::PartitionPersistence::open_with_capacity(
        &Path::new(&directory).join("prepares-0"),
        prepares[2].header().group,
        PREFIX.created_revision,
        crate::WalStorage::new(disk_io),
        journal::partition_journal::PARTITION_WAL_BYTES_MAX,
        iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
    )
    .await
    .unwrap();
    assert_eq!(wal.checkpoint_op(), 0);
    assert_eq!(recovered.last().unwrap().as_slice(), prepares[2].as_slice());
}

async fn persist_adopted_view(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) {
    assert!(!receiver.persist_superblock_if_needed().await);
    let crate::PartitionIoStep::Ready(plan) = receiver.resume_io(config).await else {
        panic!("adoption must persist before the install starts");
    };
    assert_eq!(
        plan.continuation,
        crate::PartitionIoContinuation::Superblock
    );
    Box::pin(execute_partition_io_plan(receiver, config, plan)).await;
    assert!(receiver.persist_superblock_if_needed().await);
}

fn advance_commit_in_view(receiver: &IggyPartition<IggyMessageBus>, commit: u64) {
    assert!(matches!(
        commit_in_view(receiver, commit),
        CommitOutcome::Advanced
    ));
}

fn commit_in_view(receiver: &IggyPartition<IggyMessageBus>, commit: u64) -> CommitOutcome {
    let consensus = receiver.consensus();
    let view = consensus.view();
    consensus.handle_commit(&CommitEntry::new(
        consensus.group(),
        receiver.created_revision(),
        view,
        commit,
        1,
        HeartbeatState::Eager,
        consensus.primary_index(view),
        0,
    ))
}

async fn queue_offer(
    receiver: &mut IggyPartition<IggyMessageBus>,
    offer: &PartitionStateTransferOffer,
) {
    Box::pin(install_with_chain(
        receiver,
        offer,
        &offer.chain.as_ref().unwrap().1,
    ))
    .await
    .unwrap();
}

async fn drive_install_until(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    mut reached: impl FnMut(&IggyPartition<IggyMessageBus>) -> bool,
) {
    compio::time::timeout(Duration::from_secs(5), async {
        while !reached(receiver) {
            match receiver.resume_io(config).await {
                PartitionIoStep::Ready(plan) => {
                    Box::pin(execute_partition_io_plan(receiver, config, plan)).await;
                }
                PartitionIoStep::Progress => {}
                PartitionIoStep::Pending => compio::time::sleep(Duration::from_millis(1)).await,
                PartitionIoStep::WireActions(_)
                | PartitionIoStep::Transition(_)
                | PartitionIoStep::PrimaryTransfer(_)
                | PartitionIoStep::ViewApplied { .. }
                | PartitionIoStep::QuarantineFinished(_)
                | PartitionIoStep::TransferReady
                | PartitionIoStep::InstallFinished { .. } => {
                    panic!("install stopped before the test checkpoint");
                }
            }
        }
    })
    .await
    .unwrap();
}

#[compio::test]
async fn given_a_waiting_replica_with_unreplayed_wal_when_remote_is_missing_should_keep_wal() {
    Box::pin(assert_unreplayed_wal_survives_missing_remote(false)).await;
}

#[compio::test]
async fn given_a_waiting_replica_with_unreplayed_wal_when_remote_disappears_should_keep_backup() {
    Box::pin(assert_unreplayed_wal_survives_missing_remote(true)).await;
}

async fn assert_unreplayed_wal_survives_missing_remote(after_swap: bool) {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, receiver, headers) = Box::pin(receiver_with_wal_prepares(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    drop(receiver);
    crate::state_transfer::mark_materialization_missing(&directory, 0)
        .await
        .unwrap();
    let reopen = async || {
        let mut replica = Box::new(test_partition_with_replicas(3));
        set_offset_dirs_under(&mut replica, Path::new(&directory));
        replica.set_partition_dir(directory.clone());
        replica.set_io_notifier(
            Rc::new(|_, _| {}),
            crate::largest_legal_job_charge().unwrap(),
        );
        replica.open_persistence().await.unwrap();
        replica
    };
    let mut receiver = Box::pin(reopen()).await;
    assert!(receiver.requires_state_transfer());
    assert!(!receiver.log.journal().inner.holds_op(3));
    assert_eq!(
        receiver.persistence.as_ref().unwrap().checksum(3),
        Some(headers[2].checksum)
    );
    if after_swap {
        let superblock = Rc::new(PingPongSuperblock::open(&directory).await.unwrap());
        receiver.set_superblock(superblock, None);
        receiver
            .consensus()
            .set_state_transfer_stage(StateTransferStage::Fetching);
        receiver
            .consensus()
            .set_state_transfer_stage(StateTransferStage::Installing);
    } else {
        lose(&store, 2, SegmentObject::Log).await;
    }
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    if after_swap {
        Box::pin(drive_through_final_frontier(&mut receiver, &config)).await;
        assert_eq!(
            receiver.persistence.as_ref().unwrap().checkpoint_op(),
            offer.commit_op
        );
        lose(&store, 2, SegmentObject::Log).await;
    }
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    drop(receiver);
    if after_swap {
        crate::install_backup::recover(Path::new(&directory))
            .await
            .unwrap();
    }
    let restarted = Box::pin(reopen()).await;
    assert_eq!(restarted.persistence.as_ref().unwrap().checkpoint_op(), 0);
    assert_eq!(
        restarted.persistence.as_ref().unwrap().checksum(3),
        Some(headers[2].checksum)
    );
}

#[compio::test]
async fn given_start_view_commits_only_in_wal_when_remote_is_missing_should_refuse_install() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, headers) = Box::pin(receiver_with_wal_prepares(root.path())).await;
    adopt_with_missing_head(&receiver, 1, 3, &headers);
    assert!(receiver.consensus().adopted_view_committed(&headers[2]));
    Box::pin(receiver.commit_journal(&config)).await;
    assert_eq!(receiver.consensus().commit_min(), 0);
    assert_eq!(receiver.offset_frontier(), 0);

    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_none());
    assert_eq!(receiver.offset_frontier(), 0);
    assert_eq!(receiver.persistence.as_ref().unwrap().checkpoint_op(), 0);
    assert_eq!(
        receiver.persistence.as_ref().unwrap().checksum(3),
        Some(headers[2].checksum)
    );
}

#[compio::test]
async fn given_start_view_commits_only_in_wal_when_remote_disappears_after_preflight_should_keep_backup()
 {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, headers) = Box::pin(receiver_with_wal_prepares(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    let superblock = Rc::new(PingPongSuperblock::open(&directory).await.unwrap());
    receiver.set_superblock(superblock, None);
    adopt_with_missing_head(&receiver, 1, 3, &headers);
    Box::pin(persist_adopted_view(&mut receiver, &config)).await;
    let original = receiver.log.journal().inner.repair_entry(3).unwrap();
    receiver.consensus().begin_state_transfer_await();
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Installing);
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    Box::pin(drive_through_final_frontier(&mut receiver, &config)).await;
    assert_eq!(
        receiver.persistence.as_ref().unwrap().checkpoint_op(),
        offer.commit_op
    );
    lose(&store, 2, SegmentObject::Log).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_some());
    let disk_io = receiver.disk_io();
    drop(receiver);

    crate::install_backup::recover(Path::new(&directory))
        .await
        .unwrap();
    let (wal, prepares) = crate::PartitionPersistence::open_with_capacity(
        &Path::new(&directory).join("prepares-0"),
        headers[2].group,
        PREFIX.created_revision,
        crate::WalStorage::new(disk_io),
        journal::partition_journal::PARTITION_WAL_BYTES_MAX,
        iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
    )
    .await
    .unwrap();
    assert_eq!(wal.checkpoint_op(), 0);
    assert_eq!(prepares.last().unwrap().as_slice(), original.as_slice());
}

#[compio::test]
async fn given_a_commit_heartbeat_during_preflight_should_check_the_same_wal_overlap() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, headers) = Box::pin(receiver_with_wal_prepares(root.path())).await;
    adopt_with_missing_head(&receiver, 1, 2, &headers);
    assert!(!receiver.consensus().adopted_view_committed(&headers[2]));
    lose(&store, 2, SegmentObject::Log).await;
    let (reached, mut waiting) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    attach(
        &mut receiver,
        Rc::new(CancelledCheckStore {
            store,
            recheck: false,
            reached: RefCell::new(Some(reached)),
            release: RefCell::new(Some(gate)),
        }),
    );
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    Box::pin(drive_install_until(&mut receiver, &config, |_| {
        waiting.try_recv().unwrap().is_some()
    }))
    .await;

    advance_commit_in_view(&receiver, 3);
    release.send(()).unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_none());
    assert_eq!(receiver.consensus().commit_min(), 0);
    assert_eq!(receiver.persistence.as_ref().unwrap().checkpoint_op(), 0);
}

#[compio::test]
async fn given_an_ambiguous_wal_overlap_should_refuse_before_the_frontier_write() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, headers) = Box::pin(receiver_with_wal_prepares(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    let superblock = Rc::new(PingPongSuperblock::open(&directory).await.unwrap());
    receiver.set_superblock(superblock, None);
    adopt_with_missing_head(&receiver, 1, 2, &headers);
    Box::pin(persist_adopted_view(&mut receiver, &config)).await;
    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_none());
    assert!(!Path::new(&directory).join(".install-backup").exists());
    assert_eq!(receiver.consensus().commit_max(), 2);
    assert_eq!(receiver.offset_frontier(), 0);
    assert_eq!(receiver.persistence.as_ref().unwrap().checkpoint_op(), 0);
    assert!(receiver.log.journal().inner.holds_op(3));
}

#[compio::test]
async fn given_the_offer_checkpoint_rules_out_a_prepare_should_not_require_its_remote_object() {
    let (_directory, offer, store, prepares) = Box::pin(offer_with_sealed_prepares()).await;
    let root = tempfile::tempdir().unwrap();
    let (_config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    let op = offer.commit_op - 1;
    let divergent = stamped_segment_prepare(op, 0, 5, b"diverged", op);
    assert_ne!(prepares[6].header().parent, divergent.header().checksum);
    receiver
        .append_repaired_send_messages(divergent)
        .await
        .unwrap();
    assert!(receiver.log.journal().inner.holds_op(op));
    lose(&store, 4, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(outcome.applied_commit_op, offer.commit_op);
}

#[compio::test]
async fn given_a_missing_remote_object_in_a_gap_between_proven_batches_should_allow_install() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (_config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    let first = stamped_segment_prepare(1, 0, 0, b"before-gap", 1);
    let last = stamped_segment_prepare(2, first.header().checksum, 4, b"after-gap", 2);
    for prepare in [first, last] {
        receiver
            .append_repaired_send_messages(prepare)
            .await
            .unwrap();
    }
    receiver.consensus().sequencer().set_sequence(2);
    receiver.consensus().advance_commit_max(2);
    assert_eq!(receiver.offset_frontier(), 0);
    assert_eq!(
        receiver.log.journal().inner.oldest_resident_offset(),
        Some(0)
    );
    assert_eq!(receiver.mint_frontier(), 5);
    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(outcome.applied_commit_op, offer.commit_op);
}

#[compio::test]
async fn given_proven_or_recovered_unapplied_wal_commits_should_check_the_remote_replacement() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    lose(&store, 2, SegmentObject::Log).await;
    for recovered in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (_config, mut receiver, _) = Box::pin(receiver_with_wal_prepares(root.path())).await;
        receiver.consensus().advance_commit_max(3);
        if recovered {
            // Model a replay with a WAL commit point but no locally applied ops.
            receiver.recovered_commit = 3;
            receiver.consensus().fence_view_log(4, 4);
            assert_eq!(receiver.fence_floor(), 3);
        } else {
            assert!(receiver.consensus().view_log_entry_proven(3));
        }
        assert_eq!(receiver.consensus().commit_min(), 0);
        assert_eq!(receiver.offset_frontier(), 0);
        attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
        Box::pin(queue_offer(&mut receiver, &offer)).await;
        let outcome = Box::pin(finish_install_io(&mut receiver)).await;
        assert!(
            matches!(
                outcome,
                Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
            ),
            "{outcome:?}"
        );
        assert_eq!(receiver.persistence.as_ref().unwrap().checkpoint_op(), 0);
    }
}

async fn receiver_with_resident_prepares(
    root: &Path,
    count: u64,
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let (config, mut receiver) = Box::pin(receiver_on_disk(root)).await;
    receiver.runtime_options.messages_required_to_save = Some(100);
    for (op, record) in (1..).zip(segment_records(count)) {
        Box::pin(journal_send_record(&mut receiver, op, &record)).await;
    }
    (config, receiver)
}

#[compio::test]
async fn given_a_short_local_log_when_installing_a_verified_remote_copy_should_restore_its_bytes() {
    let (_root, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;

    let expected = Box::pin(polled(&mut origin, PollingStrategy::offset(0), 2)).await;
    assert_eq!((expected.0, expected.1), (Some(1), 2));

    for inline in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut receiver) =
            Box::pin(receiver_with_wal(root.path(), &segment_records(3))).await;
        let log = config.get_messages_path(1, 1, 0, 0);
        std::fs::File::options()
            .write(true)
            .open(&log)
            .unwrap()
            .set_len(1)
            .unwrap();

        attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
        let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
        let outcome = if inline {
            Box::pin(receiver.install_state_transfer_with_chain(
                &config,
                offer.commit_op,
                staged,
                &offer.offsets.1,
                Some(chain),
            ))
            .await
        } else {
            receiver
                .queue_state_transfer_install_with_chain(
                    offer.commit_op,
                    staged,
                    &offer.offsets.1,
                    Some(chain),
                    0,
                )
                .unwrap();
            Box::pin(finish_install_io(&mut receiver)).await
        };
        assert_eq!(outcome.unwrap().applied_commit_op, offer.commit_op);
        drop(receiver);

        let mut reopened =
            Box::pin(super::super::linked_gap_files::reboot_with(&config, |_| {})).await;
        assert_eq!(locations(&reopened)[0], SegmentLocation::Remote);
        attach(&mut reopened, Rc::clone(&store) as Rc<dyn RemoteObjects>);
        assert_eq!(
            Box::pin(polled(&mut reopened, PollingStrategy::offset(0), 2)).await,
            expected
        );
    }
}

#[compio::test]
async fn given_an_unaccepted_trim_when_its_only_replacement_is_missing_should_keep_the_retired_log()
{
    let records = segment_records(ORIGIN_OPS);
    let (origin_dir, mut origin) = Box::pin(tiered_partition(&records, 0)).await;
    confirm(&mut origin, &ORIGIN_SEALED);
    let store = Box::pin(store_sealed(&mut origin, origin_dir.path())).await;
    Box::pin(evict(&mut origin, 1, KEEP_NOTHING)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    lose(&store, 0, SegmentObject::Log).await;

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    receiver.open_segment_chain(PREFIX).await.unwrap();
    Box::pin(commit_records(&mut receiver, 1, &records[..2])).await;
    Box::pin(receiver.rotate_segment(&config)).await.unwrap();
    drop(receiver);

    // Reopen from disk so the journal cannot supply another copy of the retired bytes.
    let mut receiver = Box::pin(reboot(&config)).await;
    let directory = config.get_partition_path(1, 1, 0);
    set_offset_dirs_under(&mut receiver, Path::new(&directory));
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    assert_ne!(original, [] as [u8; 0]);

    // Lose the failed completion: the retired log still needs a proven replacement.
    let chain = chain_path(&directory);
    let saved = root.path().join("saved-chain");
    std::fs::rename(&chain, &saved).unwrap();
    let result = receiver
        .capture_segment_removal()
        .unwrap()
        .execute(&receiver.storage())
        .await;
    assert!(matches!(result, crate::io::RetentionIoResult::TrimFailed));
    std::fs::rename(saved, chain).unwrap();
    assert!(receiver.retention_trim_pending());
    assert!(receiver.fatal().is_none());
    assert_eq!(receiver.chain_trim_point(), None);
    assert_eq!(receiver.untrimmed_local_segment_range(), Some((0, 1)));
    assert_eq!(extents(&receiver), [(2, 2, 0)]);
    assert_eq!(receiver.log.journal().inner.oldest_resident_offset(), None);
    assert!(receiver.persistence.is_none());

    attach(&mut receiver, store);
    Box::pin(queue_offer(&mut receiver, &offer)).await;
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
        ),
        "{outcome:?}"
    );
    assert_eq!(std::fs::read(&log).unwrap(), original);
    assert_eq!(receiver.untrimmed_local_segment_range(), Some((0, 1)));
}

#[compio::test]
async fn given_a_missing_remote_replacement_when_installing_should_keep_unflushed_committed_bytes()
{
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 3)).await;
    receiver.consensus().advance_commit_max(3);
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.consensus().commit_min(), 3);
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(file_len(Path::new(&log)), 0);
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(
        receiver.log.journal().inner.oldest_resident_offset(),
        Some(0)
    );
    let before = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((before.0, before.1), (Some(2), 1));
    assert_ne!(before.2, [] as [u8; 0]);

    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert_eq!(file_len(Path::new(&log)), 0);
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(receiver.consensus().commit_min(), 3);
    assert!(receiver.fatal().is_none());
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await,
        before
    );
}

#[compio::test]
async fn given_an_inflight_commit_when_installing_should_check_its_remote_replacement() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 3)).await;
    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    lose(&store, 2, SegmentObject::Log).await;
    attach(&mut receiver, store);

    // Select the commit, but leave its application to the owner, which must
    // finish it before driving the queued install.
    receiver.consensus().advance_commit_max(3);
    assert!(matches!(
        receiver.resume_io(&config).await,
        crate::PartitionIoStep::Progress
    ));
    assert!(receiver.pending_commit.is_some());
    assert_eq!(receiver.consensus().commit_min(), 0);
    receiver
        .queue_state_transfer_install_with_chain(
            offer.commit_op,
            staged,
            &offer.offsets.1,
            Some(&offer.chain.as_ref().unwrap().1),
            0,
        )
        .unwrap();

    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
        ),
        "{outcome:?}"
    );
    assert_eq!(receiver.consensus().commit_min(), 3);
    assert_eq!(
        file_len(Path::new(&config.get_messages_path(1, 1, 0, 0))),
        0
    );
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

#[compio::test]
async fn given_no_identity_proof_for_an_overlapping_prepare_through_the_cut_should_require_remote()
{
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_resident_prepares(root.path(), 5)).await;
    receiver.consensus().advance_commit_max(3);
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(receiver.mint_frontier(), 5);
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(file_len(Path::new(&log)), 0);

    // The receiver has not applied offset 4, but nothing rules out its
    // prepare from the offered prefix.
    lose(&store, 4, SegmentObject::Log).await;
    attach(&mut receiver, store);
    Box::pin(install_with_chain(
        &mut receiver,
        &offer,
        &offer.chain.as_ref().unwrap().1,
    ))
    .await
    .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 4 })
        ),
        "{outcome:?}"
    );
}

#[compio::test]
async fn given_an_unacked_prepare_above_the_cut_when_installing_should_leave_it_to_repair() {
    for committed in [false, true] {
        let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
        let offer = Box::pin(serve_offer(&mut origin)).await;
        let root = tempfile::tempdir().unwrap();
        let (_config, mut receiver, _) = Box::pin(receiver_with_wal_prepares(root.path())).await;
        let above_cut = offer.commit_op + 1;
        let prepare = stamped_segment_prepare(above_cut, 0, 4, b"above-cut", above_cut);
        receiver
            .append_repaired_send_messages(prepare)
            .await
            .unwrap();
        assert!(receiver.log.journal().inner.holds_op(above_cut));
        assert_eq!(receiver.persistence.as_ref().unwrap().head(), 3);
        if committed {
            receiver.consensus().advance_commit_max(above_cut);
        }
        lose(&store, 4, SegmentObject::Log).await;
        attach(&mut receiver, store);
        Box::pin(install_with_chain(
            &mut receiver,
            &offer,
            &offer.chain.as_ref().unwrap().1,
        ))
        .await
        .unwrap();
        let outcome = Box::pin(finish_install_io(&mut receiver)).await.unwrap();
        assert_eq!(outcome.applied_commit_op, offer.commit_op);
    }
}

#[compio::test]
async fn given_a_cancelled_local_wal_drain_when_retry_is_invalid_should_release_the_drain() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    receiver.open_persistence().await.unwrap();
    let wal = Rc::clone(receiver.persistence.as_ref().unwrap());
    let offsets = crate::state_transfer::ConsumerOffsetsWire {
        dedup_capacity: receiver.dedup().capacity(),
        prepare_checksum: Some(0),
        ..Default::default()
    }
    .encode();
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let writer = hold_wal_writer(&wal);
    let mut install = Box::pin(receiver.install_state_transfer(&config, 0, Vec::new(), &offsets));
    assert!(futures::poll!(install.as_mut()).is_pending());
    drop(install);
    assert!(!wal.has_capacity(1_024));
    writer.await;

    let rejected = Box::pin(receiver.install_state_transfer(&config, 0, Vec::new(), &[])).await;
    assert!(
        matches!(rejected, Err(PartitionInstallError::Offsets(_))),
        "{rejected:?}"
    );
    assert!(wal.has_capacity(1_024));
    assert!(receiver.transition.is_none());
    assert_eq!(std::fs::read(&log).unwrap(), original);
    assert!(receiver.fatal().is_none());

    receiver
        .queue_state_transfer_install(0, Vec::new(), &offsets, 0)
        .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(outcome.applied_commit_op, 0);
    assert!(wal.has_capacity(1_024));
}
