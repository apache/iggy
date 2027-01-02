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

use super::transfer_rearm::{arm_missing_voter, receiver};
use super::*;
use crate::MetadataSubmit;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{PrepareProgressHeader, RequestStartViewHeader};
use partitions::state_transfer::PendingTransferRearm;

/// A re-arm backoff far past anything the tests below tick through.
const REARM_BACKOFF_TICKS: u64 = 1024;

/// A backup lagging below [`LAGGING_COMMIT_MAX`] whose transfers failed, so a
/// re-arm against `peer` waits out a long backoff.
fn waiting_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    peer: u8,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let mut backup = repairing_backup(bus, namespace, 0, LAGGING_COMMIT_MAX);
    backup.set_repair(None);
    backup.transfer_rearm = Some(PendingTransferRearm {
        peer,
        retry_at: REARM_BACKOFF_TICKS,
        priority: false,
        slot_deferred: false,
    });
    backup
}

/// The backoff charged the failures of the old primary. A newer view whose
/// primary the re-arm already names makes it due at once, and a repeated
/// `StartView` of the current view keeps the wait.
#[compio::test]
async fn given_a_long_re_arm_when_its_peer_starts_a_newer_view_should_make_it_due() {
    /// Led by [`REPAIR_PRIMARY`], like [`REPAIR_VIEW`].
    const NEW_VIEW: u32 = REPAIR_VIEW + 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
    let head = *prepares.last().unwrap().header();
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    partitions.insert(namespace, waiting_backup(&bus, namespace, REPAIR_PRIMARY));
    let rearm = || partitions.get_by_ns(&namespace).unwrap().transfer_rearm;

    for view in [REPAIR_VIEW, NEW_VIEW] {
        owner
            .on_start_view(start_view_suffix(
                namespace,
                view,
                LAGGING_COMMIT_MAX,
                LAGGING_COMMIT_MAX,
                &[head],
            ))
            .await;
        let pending = rearm().unwrap();
        assert_eq!(pending.peer, REPAIR_PRIMARY);
        if view == REPAIR_VIEW {
            assert_eq!(pending.retry_at, REARM_BACKOFF_TICKS);
        } else {
            assert!(pending.retry_at <= owner.ticks());
        }
    }
    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .log_view(),
        NEW_VIEW
    );
}

/// Op of the head that a newer view starts at after it discarded the ops of
/// an accepted offer above it.
const DISCARDED_HEAD: u64 = LAGGING_COMMIT_MIN + 1;

/// A backup under `replicated` durability that accepted the offer of
/// `offer_view` through [`LAGGING_COMMIT_MAX`] and pulled every byte of it.
fn completed_pull(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    offer_view: u32,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let mut backup = repairing_backup(bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
    backup.set_repair(None);
    complete_pull(owner, backup, offer_view)
}

/// The bytes of the one artifact that [`complete_pull`] pulled.
const PULLED_OFFSETS: &[u8] = b"offsets";

/// The manifest entry of [`PULLED_OFFSETS`].
fn pulled_artifact() -> StateArtifact {
    StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, PULLED_OFFSETS)
}

/// `backup` under `replicated` durability, once it accepted the offer of
/// `offer_view` through [`LAGGING_COMMIT_MAX`] and pulled every byte of it.
fn complete_pull(
    owner: &IoTestShard,
    mut backup: IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    offer_view: u32,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    backup.set_runtime_options(TopicRuntimeOptions {
        durability: Durability::Replicated,
        ..TopicRuntimeOptions::default()
    });
    backup.consensus().begin_state_transfer_await();
    backup
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    backup.set_transfer(Some(PartitionTransferSession {
        nonce: 1,
        peer: REPAIR_PRIMARY,
        commit_op: LAGGING_COMMIT_MAX,
        offer_view,
        artifacts: vec![TransferArtifact::Pending(ArtifactProgress {
            entry: pulled_artifact(),
            buf: PULLED_OFFSETS.to_vec(),
        })],
        target_accepted: true,
        hash_seals: false,
        idle_ticks: 0,
        spill: None,
        scan: None,
        seed: None,
        pulled_len: 0,
        slot: owner.plane.partitions().transfer_slot(),
    }));
    backup
}

/// Under `replicated` durability a view change can discard ops that the
/// primary of an older view applied, and an offer of that view holds them.
/// Adopting a newer view drops a pull of such an offer and pulls again from
/// the new primary, or the install would bring the discarded ops back. An
/// offer of the adopted view stays.
#[compio::test]
async fn given_an_accepted_pull_when_a_newer_view_discards_its_ops_should_pull_again_from_the_new_primary()
 {
    /// Led by [`REPAIR_NEXT_PEER`].
    const NEW_VIEW: u32 = REPAIR_VIEW + 2;
    for (offer_view, dropped) in [(REPAIR_VIEW, true), (NEW_VIEW, false)] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
        let head = *prepares[usize::try_from(DISCARDED_HEAD).unwrap() - 1].header();
        let partitions = owner.plane.partitions();
        drop(partitions.remove(&namespace));
        partitions.insert(
            namespace,
            completed_pull(&owner, &bus, namespace, offer_view),
        );

        owner
            .on_start_view(start_view_suffix(
                namespace,
                NEW_VIEW,
                DISCARDED_HEAD,
                DISCARDED_HEAD,
                &[head],
            ))
            .await;

        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert_eq!(partition.consensus().log_view(), NEW_VIEW);
        assert_eq!(
            partition.transfer().is_none(),
            dropped,
            "offer of view {offer_view}: the pull through op {LAGGING_COMMIT_MAX} after a view \
             that starts at op {DISCARDED_HEAD}"
        );
        if dropped {
            assert_eq!(
                partition.transfer_rearm.map(|rearm| rearm.peer),
                Some(REPAIR_NEXT_PEER)
            );
        }
    }
}

/// Under `replicated` durability a replica that voted for a newer view has
/// not adopted it yet when its local writes land, and a complete pull of an
/// older view's offer would install then. The view it joins can discard ops
/// of that offer, and the replica would refuse the view after the install.
/// The pull never begins its install: the replica pulls again from the
/// primary of the view it voted for, without a charge.
#[compio::test]
async fn given_a_complete_pull_of_an_older_view_when_the_replica_voted_for_a_newer_view_should_not_install()
 {
    /// Led by [`REPAIR_NEXT_PEER`].
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    partitions.insert(
        namespace,
        completed_pull(&owner, &bus, namespace, REPAIR_VIEW),
    );
    owner
        .on_message(view_control_message(
            namespace,
            Command::StartViewChange,
            VOTE_VIEW,
            REPAIR_PRIMARY,
        ))
        .await;
    {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        let consensus = partition.consensus();
        assert_eq!(
            (consensus.view(), consensus.log_view()),
            (VOTE_VIEW, REPAIR_VIEW)
        );
        assert!(!partition.history_is_busy());
        assert!(partition.transfer().is_some());
    }
    while owner.inbox.try_recv().is_ok() {}

    owner
        .on_partition_transfer_progress(namespace.inner())
        .await;

    assert!(
        !install_began(&owner),
        "the pull of view {REPAIR_VIEW} began its install"
    );
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.transfer().is_none());
    let rearm = partition.transfer_rearm.expect("the replica pulls again");
    assert_eq!(rearm.peer, REPAIR_NEXT_PEER);
    assert!(
        rearm.retry_at <= owner.ticks() + 1,
        "the dropped pull charged a backoff"
    );
}

/// A replica whose own view changes raised its view, with no quorum that
/// joined them, cast no vote in those views, and no view above the offer
/// can count on it. The primary of the group's view serves the only offer
/// that it can install, so a complete pull of that offer installs.
#[compio::test]
async fn given_a_complete_pull_when_this_replica_raised_its_view_alone_should_install() {
    const LONE_VIEW: u32 = REPAIR_VIEW + 5;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut consensus = VsrConsensus::new(
        1,
        REPAIR_BACKUP,
        3,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.set_view(LONE_VIEW);
    consensus.set_log_view(REPAIR_VIEW);
    consensus.init();
    consensus.restore_commit_state(LAGGING_COMMIT_MIN, LAGGING_COMMIT_MIN);
    consensus.advance_commit_max(LAGGING_COMMIT_MAX);
    assert!(!consensus.acks_fenced_in(REPAIR_VIEW));
    let backup = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    partitions.insert(namespace, complete_pull(&owner, backup, REPAIR_VIEW));
    while owner.inbox.try_recv().is_ok() {}

    owner
        .on_partition_transfer_progress(namespace.inner())
        .await;

    assert!(
        install_began(&owner),
        "the pull of view {REPAIR_VIEW} did not install in a view that this replica raised alone"
    );
}

/// Under `replicated` durability a recovering replica answers a view change
/// with an empty vote, which raises no view of its own, and a late answer to
/// its view probe can then start the older view. A complete pull of an
/// offer of that view must not install, with or without that answer: the
/// view it voted for can discard ops of the offer.
#[compio::test]
async fn given_a_complete_pull_after_an_empty_vote_when_a_late_probe_reply_starts_the_offer_view_should_not_install()
 {
    /// Led by [`REPAIR_NEXT_PEER`].
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    for late_probe_reply in [false, true] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
        let head = *prepares.last().unwrap().header();
        let partitions = owner.plane.partitions();
        drop(partitions.remove(&namespace));
        partitions.insert(
            namespace,
            completed_pull(&owner, &bus, namespace, REPAIR_VIEW),
        );
        cast_empty_vote(&owner, namespace, VOTE_VIEW).await;
        if late_probe_reply {
            owner
                .on_start_view(start_view_suffix(
                    namespace,
                    REPAIR_VIEW,
                    LAGGING_COMMIT_MAX,
                    LAGGING_COMMIT_MAX,
                    &[head],
                ))
                .await;
            let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
            assert!(consensus.is_normal(), "the probe reply starts the view");
            assert_eq!(consensus.view(), REPAIR_VIEW);
        }
        while owner.inbox.try_recv().is_ok() {}

        owner
            .on_partition_transfer_progress(namespace.inner())
            .await;

        assert!(
            !install_began(&owner),
            "late probe reply {late_probe_reply}: the pull of view {REPAIR_VIEW} began its install"
        );
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert_eq!(
            (
                partition.transfer().is_none(),
                partition.transfer_rearm.is_some()
            ),
            (true, true),
            "late probe reply {late_probe_reply}: (pull dropped, re-arm scheduled)"
        );
    }
}

/// An offer of the view below the empty vote is refused on arrival, before
/// the reuse scan, so the replica downloads nothing that its install would
/// refuse.
#[compio::test]
async fn given_an_empty_vote_when_an_offer_of_an_older_view_arrives_should_refuse_it_before_the_reuse_scan()
 {
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = completed_pull(&owner, &bus, namespace, REPAIR_VIEW);
    let session = backup.transfer_mut().unwrap();
    session.target_accepted = false;
    session.artifacts.clear();
    let nonce = session.nonce;
    backup
        .consensus()
        .set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    let incarnation = backup.created_revision();
    partitions.insert(namespace, backup);
    cast_empty_vote(&owner, namespace, VOTE_VIEW).await;
    let offered = [StateArtifact::for_bytes(
        artifact_kind::CONSUMER_OFFSETS,
        0,
        b"offsets",
    )];

    owner
        .on_message(MessageBag::StateTransferTarget(renewal_answer(
            namespace,
            nonce,
            incarnation,
            Some(&offered),
        )))
        .await;

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert_eq!(
        (
            partition.transfer().is_none(),
            partition.transfer_rearm.is_some()
        ),
        (true, true),
        "(session dropped before the reuse scan, re-arm scheduled)"
    );
}

/// A re-arm after an empty vote could only reach the primary of the view
/// that the vote fenced, and its offer is refused after a build on that
/// primary. The re-arm waits instead, also once a late probe reply starts
/// that view, and the adoption of the view that the replica voted for makes
/// it due.
#[compio::test]
async fn given_an_empty_vote_when_a_re_arm_is_due_should_wait_for_the_view_it_voted_for() {
    /// Led by [`REPAIR_NEXT_PEER`].
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    const FENCED_TICKS: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
    let head = *prepares.last().unwrap().header();
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = waiting_backup(&bus, namespace, REPAIR_PRIMARY);
    backup.set_runtime_options(TopicRuntimeOptions {
        durability: Durability::Replicated,
        ..TopicRuntimeOptions::default()
    });
    backup.transfer_rearm.as_mut().unwrap().retry_at = 0;
    partitions.insert(namespace, backup);
    cast_empty_vote(&owner, namespace, VOTE_VIEW).await;
    let armed_peer = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .map(|session| session.peer)
    };

    for view in [REPAIR_VIEW, VOTE_VIEW] {
        owner
            .on_start_view(start_view_suffix(
                namespace,
                view,
                LAGGING_COMMIT_MAX,
                LAGGING_COMMIT_MAX,
                &[head],
            ))
            .await;
        assert_eq!(
            partitions
                .get_by_ns(&namespace)
                .unwrap()
                .consensus()
                .log_view(),
            view
        );
        if view == REPAIR_VIEW {
            for _ in 0..FENCED_TICKS {
                assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            }
            assert_eq!(
                (
                    armed_peer(),
                    partitions
                        .get_by_ns(&namespace)
                        .unwrap()
                        .transfer_rearm
                        .is_some(),
                ),
                (None, true),
                "(pull armed, re-arm kept) in the view that the vote fenced"
            );
        } else {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            assert_eq!(armed_peer(), Some(REPAIR_NEXT_PEER));
        }
    }
}

/// A re-arm that its vote parks names its donor, yet must not hold the head
/// of the queue for that donor: another group of the shard that needs the
/// same donor pulls meanwhile.
#[compio::test]
async fn given_a_re_arm_parked_by_its_vote_when_another_group_needs_its_donor_should_let_that_group_pull()
 {
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [parked, waiting] = [1, 2].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&owner, &bus, directory.path(), parked).await;
    {
        let partition = partitions.get_mut_by_ns(&parked).unwrap();
        assert!(!partition.acknowledges_only_written_prepares());
        partition.schedule_transfer_rearm(REPAIR_PRIMARY, 0);
    }
    cast_empty_vote(&owner, parked, VOTE_VIEW).await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    let partition = partitions.peek_by_ns(&parked).unwrap();
    assert_eq!(
        (
            partition.transfer().is_some(),
            partition.transfer_rearm.is_some()
        ),
        (false, true),
        "(pull armed, re-arm kept) for the group that its vote parks"
    );

    arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());

    assert!(
        partitions
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_some(),
        "the group that its vote parks kept the donor from the other group"
    );
}

/// The group can stay below the vote of a replica for good, when no quorum
/// joined the view change that it voted in, and the commits of its primary
/// keep the replica from voting to leave. While its re-arm waits, the
/// replica probes with the view of its vote once per retry interval, which
/// makes that primary lead the group up to it, and asks no donor.
#[compio::test]
async fn given_a_re_arm_parked_by_its_vote_when_the_group_stays_below_it_should_probe_with_the_vote_once_per_retry()
 {
    const VOTE_VIEW: u32 = REPAIR_VIEW + 2;
    const RETRY_TICKS: u32 = 4;
    const RETRIES: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(Cell::new(0_usize));
    let probes = Rc::new(RefCell::new(Vec::new()));
    let (counted, recorded) = (Rc::clone(&requests), Rc::clone(&probes));
    bus.set_replica_forward_fn(Box::new(move |replica, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        let command = message.header().command;
        if command == Command::RequestStateTransfer {
            counted.set(counted.get() + 1);
        } else if command == Command::RequestStartView && replica == REPAIR_PRIMARY {
            let probe = Message::<RequestStartViewHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            recorded.borrow_mut().push(probe.header().view);
        }
        Ok(())
    }));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(RETRY_TICKS);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, LAGGING_COMMIT_MAX).await;
    let head = *prepares.last().unwrap().header();
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = waiting_backup(&bus, namespace, REPAIR_PRIMARY);
    backup.set_runtime_options(TopicRuntimeOptions {
        durability: Durability::Replicated,
        ..TopicRuntimeOptions::default()
    });
    backup.transfer_rearm.as_mut().unwrap().retry_at = 0;
    partitions.insert(namespace, backup);
    cast_empty_vote(&owner, namespace, VOTE_VIEW).await;
    owner
        .on_start_view(start_view_suffix(
            namespace,
            REPAIR_VIEW,
            LAGGING_COMMIT_MAX,
            LAGGING_COMMIT_MAX,
            &[head],
        ))
        .await;
    probes.borrow_mut().clear();

    for _ in 0..RETRIES * RETRY_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert_eq!(
        (partition.consensus().view(), partition.transfer().is_none()),
        (REPAIR_VIEW, true)
    );
    assert_eq!(
        (probes.borrow().clone(), requests.get()),
        (vec![VOTE_VIEW; usize::try_from(RETRIES).unwrap()], 0),
        "(view of each probe to the primary, requests to a donor)"
    );
}

/// A primary-elect holds its re-arm until its view starts or is lost, so the
/// re-arm queues its shard for no receive slot. A queued shard that takes no
/// slot keeps every other shard from one that frees.
#[compio::test]
async fn given_a_re_arm_of_a_primary_elect_when_a_receive_slot_frees_should_leave_it_to_another_shard()
 {
    /// Led by [`REPAIR_BACKUP`], the candidate.
    const VOTE_VIEW: u32 = REPAIR_VIEW + 1;
    const OFFERED_OP: u64 = 1;
    const CAP: usize = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(CAP);
    let (other, _other_sender) = receiver(&bus, &slots, 0, 1);
    let (electing, _electing_sender) = receiver(&bus, &slots, 1, 1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, OFFERED_OP).await;
    let partitions = electing.plane.partitions();
    drop(partitions.remove(&namespace));
    // Short of a commit it knows of, or the re-arm would stand down.
    let mut candidate = repairing_backup(&bus, namespace, 0, OFFERED_OP);
    candidate.set_repair(None);
    candidate.transfer_rearm = Some(PendingTransferRearm {
        peer: REPAIR_PRIMARY,
        retry_at: 0,
        priority: false,
        slot_deferred: false,
    });
    partitions.insert(namespace, candidate);
    let offer = DvcSuffix::new(vec![*prepares[0].header()], 0, 1);
    electing
        .on_message(MessageBag::DoViewChange(do_view_change_suffix(
            namespace,
            REPAIR_PRIMARY,
            VOTE_VIEW,
            REPAIR_VIEW,
            OFFERED_OP,
            &offer,
        )))
        .await;
    let held = other.plane.partitions().try_transfer_slot(CAP).unwrap();
    for _ in 0..2 {
        assert!(electing.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let candidate = partitions.get_by_ns(&namespace).unwrap();
    assert_eq!(
        (
            candidate.consensus().is_primary_elect(),
            candidate.transfer_rearm.is_some()
        ),
        (true, true),
        "(primary-elect, re-arm kept)"
    );

    drop(held);

    assert!(
        other.plane.partitions().try_transfer_slot(CAP).is_some(),
        "the re-arm of the primary-elect kept the free receive slot from the other shard"
    );
}

/// Makes the copy of `namespace` in [`REPAIR_VIEW`] a recovering replica
/// whose log may lack acknowledged ops, and has it answer a view change to
/// `view` with an empty vote.
async fn cast_empty_vote(owner: &IoTestShard, namespace: IggyNamespace, view: u32) {
    let partitions = owner.plane.partitions();
    {
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        consensus.set_recovered_log_complete(false);
        consensus.set_recovery_election_allowed(false);
        consensus.begin_view_probe();
    }
    owner
        .on_message(view_control_message(
            namespace,
            Command::StartViewChange,
            view,
            REPAIR_PRIMARY,
        ))
        .await;
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert_eq!(
        (consensus.view(), consensus.acks_fenced_in(REPAIR_VIEW)),
        (REPAIR_VIEW, true),
        "(view, acks fenced in the offer view) after the empty vote"
    );
}

/// Whether `owner` began an install since its inbox was last drained: the
/// install withdraws the retention start of this voter first.
fn install_began(owner: &IoTestShard) -> bool {
    std::iter::from_fn(|| owner.inbox.try_recv().ok()).any(|frame| {
        matches!(
            frame,
            ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(
                MetadataSubmit::ReportClusterTransition(
                    ReportClusterTransitionRequest::RetentionStart { .. }
                )
            ))
        )
    })
}

/// A pull that holds every byte waits only for its install and asks its
/// donor for nothing. A late answer to an earlier renewal can still arrive,
/// a refusal or a new offer from a donor that rebuilt it, and neither may
/// throw the complete pull away.
#[compio::test]
async fn given_a_complete_pull_when_its_donor_refuses_or_swaps_the_offer_should_keep_the_pull() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    partitions.insert(
        namespace,
        completed_pull(&owner, &bus, namespace, REPAIR_VIEW),
    );
    let (nonce, incarnation) = {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        (
            partition.transfer().unwrap().nonce,
            partition.created_revision(),
        )
    };
    let swapped = [
        StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, b"segment"),
        StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, b"rebuilt"),
    ];

    for (case, descriptor) in [
        (
            "a refusal",
            renewal_answer(namespace, nonce, incarnation, None),
        ),
        (
            "a swapped offer",
            renewal_answer(namespace, nonce, incarnation, Some(&swapped)),
        ),
    ] {
        owner
            .on_message(MessageBag::StateTransferTarget(descriptor))
            .await;
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert_eq!(
            (
                partition.transfer().map(|session| session.nonce),
                partition.transfer_rearm.is_some(),
            ),
            (Some(nonce), false),
            "{case}: (pull kept, re-arm scheduled)"
        );
    }
}

/// While the history writes of a partition are pending, a repeat of the
/// accepted offer is settled at once. Held, it would take the place of a
/// refusal from the same donor in the same view that waits already, and the
/// pull would never see that refusal once the writes land.
#[compio::test]
async fn given_a_held_refusal_when_a_repeat_of_the_accepted_offer_arrives_should_keep_the_refusal()
{
    const REPLAYS_MAX: usize = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = completed_pull(&owner, &bus, namespace, REPAIR_VIEW);
    if let Some(TransferArtifact::Pending(progress)) =
        backup.transfer_mut().unwrap().artifacts.first_mut()
    {
        progress.buf.clear();
    }
    backup.defer_view_transition(view_control_message(
        namespace,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_NEXT_PEER,
    ));
    assert!(backup.history_is_busy());
    let (nonce, incarnation) = (backup.transfer().unwrap().nonce, backup.created_revision());
    partitions.insert(namespace, backup);

    for entries in [None, Some([pulled_artifact()])] {
        owner
            .on_message(MessageBag::StateTransferTarget(renewal_answer(
                namespace,
                nonce,
                incarnation,
                entries.as_ref().map(<[StateArtifact; 1]>::as_slice),
            )))
            .await;
    }

    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let mut held = Vec::new();
    for _ in 0..REPLAYS_MAX {
        let step = partition.resume_io(partitions.config()).await;
        if let partitions::PartitionIoStep::Transition(MessageBag::StateTransferTarget(
            descriptor,
        )) = &step
        {
            held.push(descriptor.header().available);
        } else if !matches!(step, partitions::PartitionIoStep::Transition(_)) {
            break;
        }
    }
    assert_eq!(held, vec![0], "`available` of each held descriptor");
}

/// A complete pull waits while the history writes of the partition are
/// pending. Its stall clock starts again once per retry interval, when the
/// tick checks the manifest, so the wait burns no retry of the donor and no
/// tick in between walks the manifest.
#[compio::test]
async fn given_a_complete_pull_waiting_for_local_writes_when_ticks_pass_should_restart_its_stall_clock()
 {
    const RETRY_TICKS: u32 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(RETRY_TICKS);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = completed_pull(&owner, &bus, namespace, REPAIR_VIEW);
    backup.defer_view_transition(view_control_message(
        namespace,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_NEXT_PEER,
    ));
    assert!(backup.history_is_busy());
    let nonce = backup.transfer().unwrap().nonce;
    partitions.insert(namespace, backup);

    for tick in 1..=3 * RETRY_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let partition = partitions.get_by_ns(&namespace).unwrap();
        let session = partition.transfer().expect("the complete pull stays");
        assert_eq!(session.nonce, nonce);
        assert_eq!(
            session.idle_ticks,
            tick % RETRY_TICKS,
            "the stall clock after tick {tick}"
        );
    }
}

/// The donor can drop the offer of a complete pull while its install waits,
/// and a request under its nonce would then take a slot of the donor to
/// build another. The wait asks the donor for nothing. Its answers to the
/// donor's probes go on and keep the repair tail that the donor holds for it.
#[compio::test]
async fn given_a_complete_pull_waiting_for_local_writes_when_its_stall_clock_is_due_should_ask_the_donor_for_nothing()
 {
    const RETRY_TICKS: u32 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let requests = Rc::new(Cell::new(0_usize));
    let replies = Rc::new(RefCell::new(Vec::new()));
    let (counted, recorded) = (Rc::clone(&requests), Rc::clone(&replies));
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        let command = message.header().command;
        if command == Command::RequestStateTransfer {
            counted.set(counted.get() + 1);
        } else if command == Command::PrepareProgress {
            let reply = Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = reply.header();
            recorded.borrow_mut().push((header.kind, header.ready));
        }
        Ok(())
    }));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(RETRY_TICKS);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut backup = completed_pull(&owner, &bus, namespace, REPAIR_VIEW);
    backup.defer_view_transition(view_control_message(
        namespace,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_NEXT_PEER,
    ));
    let nonce = backup.transfer().unwrap().nonce;
    let incarnation = backup.consensus().partition_incarnation();
    partitions.insert(namespace, backup);

    for _ in 0..3 * RETRY_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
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

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.history_is_busy());
    assert_eq!(
        (
            partition.transfer().map(|session| session.nonce),
            requests.get(),
            replies.borrow().clone(),
        ),
        (Some(nonce), 0, vec![(PrepareProgressHeader::REPLY, 0)]),
        "(pull kept, requests to the donor, (kind, ready) of each progress frame)"
    );
}

/// The answer of [`REPAIR_PRIMARY`] in [`REPAIR_VIEW`] to the renewal of the
/// session `nonce`: a transient refusal without `entries`, or an offer of them.
fn renewal_answer(
    namespace: IggyNamespace,
    nonce: u128,
    incarnation: u64,
    entries: Option<&[StateArtifact]>,
) -> Message<StateTransferTargetHeader> {
    let manifest = entries.map(consensus::encode_state_manifest);
    let body_len = manifest.as_ref().map_or(0, Vec::len);
    let size = size_of::<StateTransferTargetHeader>() + body_len;
    let mut descriptor = Message::<StateTransferTargetHeader>::new(size);
    if let Some(manifest) = &manifest {
        descriptor.as_mut_slice()[size_of::<StateTransferTargetHeader>()..]
            .copy_from_slice(manifest);
    }
    descriptor.transmute_header(|_, header: &mut StateTransferTargetHeader| {
        header.command = Command::StateTransferTarget;
        header.size = u32::try_from(size).unwrap();
        header.cluster = 1;
        header.replica = REPAIR_PRIMARY;
        header.view = REPAIR_VIEW;
        header.group = namespace.inner();
        header.partition_incarnation = incarnation;
        header.nonce = nonce;
        header.commit_op = LAGGING_COMMIT_MAX;
        header.commit_max = LAGGING_COMMIT_MAX;
        header.available = u8::from(manifest.is_some());
        header.unavailable_transient = u8::from(manifest.is_none());
        header.seal();
    })
}

/// A view probe that no primary answered abandons the transfer stage in
/// consensus and leaves the session open. The vote that then makes the
/// replica primary-elect closes that session without a second stage change.
#[compio::test]
async fn given_a_transfer_abandoned_by_probe_exhaustion_when_the_replica_is_elected_should_close_the_session()
 {
    /// Led by [`REPAIR_BACKUP`], the candidate.
    const VOTE_VIEW: u32 = REPAIR_VIEW + 1;
    const OFFERED_OP: u64 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, OFFERED_OP).await;
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut candidate = repairing_backup(&bus, namespace, 0, 0);
    candidate.set_repair(None);
    candidate.consensus().begin_state_transfer_await();
    candidate.set_transfer(Some(PartitionTransferSession {
        nonce: 1,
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
        slot: partitions.transfer_slot(),
    }));
    candidate
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Idle);
    partitions.insert(namespace, candidate);
    let offer = DvcSuffix::new(vec![*prepares[0].header()], 0, 1);

    owner
        .on_message(MessageBag::DoViewChange(do_view_change_suffix(
            namespace,
            REPAIR_PRIMARY,
            VOTE_VIEW,
            REPAIR_VIEW,
            OFFERED_OP,
            &offer,
        )))
        .await;

    let candidate = partitions.get_by_ns(&namespace).unwrap();
    assert!(candidate.consensus().is_primary_elect());
    assert!(candidate.transfer().is_none());
    assert_eq!(
        candidate.consensus().state_transfer_stage(),
        StateTransferStage::Idle
    );
}

/// A primary-elect repairs its merged log from the replicas that offered the
/// missing op. One that compacted the window refuses, and the elect asks the
/// next one at once, also while the sessions of other groups fill the shard's
/// ceiling: the refused session no longer counts against it.
#[compio::test]
async fn given_a_merged_log_repair_at_the_session_ceiling_when_its_source_refuses_should_ask_the_next_source()
 {
    /// Led by [`REPAIR_BACKUP`], the candidate.
    const VOTE_VIEW: u32 = REPAIR_VIEW + 1;
    const OFFERED_OP: u64 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, OFFERED_OP).await;
    let partitions = owner.plane.partitions();
    drop(partitions.remove(&namespace));
    let mut candidate = repairing_backup(&bus, namespace, 0, 0);
    candidate.set_repair(None);
    partitions.insert(namespace, candidate);
    let offer = DvcSuffix::new(vec![*prepares[0].header()], 0, 1);
    let vote = |peer| {
        MessageBag::DoViewChange(do_view_change_suffix(
            namespace,
            peer,
            VOTE_VIEW,
            REPAIR_VIEW,
            OFFERED_OP,
            &offer,
        ))
    };
    let session = || partitions.get_by_ns(&namespace).unwrap().repair().copied();
    owner.on_message(vote(REPAIR_PRIMARY)).await;
    for _ in 0..TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        if session().is_some() {
            break;
        }
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let refused = session().expect("the elect repairs the op it lacks");
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .is_primary_elect()
    );
    owner.on_message(vote(REPAIR_NEXT_PEER)).await;
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX);

    let evicted = repair_done(namespace, refused.peer, refused.nonce, OFFERED_OP + 1)
        .transmute_header(|old, header: &mut RepairRangeReplyHeader| {
            *header = old;
            header.command = Command::RangeEvicted;
            header.seal();
        });
    owner
        .on_message(MessageBag::RepairRangeReply(evicted))
        .await;
    owner
        .on_message(MessageBag::RepairRangeReply(repair_done(
            namespace,
            refused.peer,
            refused.nonce,
            OFFERED_OP,
        )))
        .await;

    let next = session().expect("the elect asks the next source");
    assert_ne!(next.peer, refused.peer);
}
