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

/// Both live replicas vote to leave [`HEADLESS_VIEW`]. The vote of the
/// candidate starts [`HEADLESS_NEXT_VIEW`] at `backup`, which holds the proven
/// log of [`HEADLESS_VIEW`] and has run nothing since its proof settled. The
/// backup sends its view change messages only after the held write of `store`
/// persists the new view, and the candidate wins the view with them.
async fn elect_beside_proven_backup(
    namespace: IggyNamespace,
    backup: &HeadlessReplica,
    candidate: &HeadlessReplica,
    store: &HeldSuperblock,
) {
    let backup_consensus = || backup.partition(namespace).consensus();
    let candidate_consensus = || candidate.partition(namespace).consensus();
    let candidate_voted = || {
        candidate.sent_to(
            HEADLESS_BACKUP,
            Command::StartViewChange,
            HEADLESS_NEXT_VIEW,
        )
    };
    assert!(backup_consensus().is_normal());
    assert!(!backup_consensus().view_log_unproven());

    let mut scratch = Vec::new();
    for _ in 0..2 * TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        if candidate_voted() {
            break;
        }
        assert!(
            candidate
                .owner
                .tick_partitions(&mut scratch)
                .await
                .is_none()
        );
    }
    assert!(
        candidate_voted(),
        "the candidate's heartbeat timeout votes to leave the view"
    );
    // Only the consensus of the backup ticks, so no persist sweep runs after its
    // proof settled. Its own vote stays unsent, and the vote of the candidate
    // completes its quorum.
    let backup_heartbeat_voted = (0..TimeoutManager::NORMAL_HEARTBEAT_TICKS)
        .flat_map(|_| advance_and_tick(backup_consensus(), consensus::PlaneKind::Partitions))
        .any(|action| {
            matches!(
                action,
                VsrAction::SendStartViewChange { view, .. } if view == HEADLESS_NEXT_VIEW
            )
        });
    assert!(
        backup_heartbeat_voted,
        "the backup's heartbeat timeout votes to leave the view"
    );
    let (entered, started) = oneshot::channel();
    let (release, held) = oneshot::channel();
    *store.entered.borrow_mut() = Some(entered);
    *store.held.borrow_mut() = Some(held);
    backup
        .owner
        .on_message(candidate.take(HEADLESS_BACKUP, Command::StartViewChange))
        .await;
    assert_eq!(backup_consensus().view(), HEADLESS_NEXT_VIEW);
    assert!(!backup_consensus().is_normal());

    vote_after_held_persist(backup, started, release, &mut scratch).await;

    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    candidate
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::DoViewChange))
        .await;
    for _ in 0..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        if candidate_consensus().is_normal() {
            break;
        }
        assert!(
            candidate
                .owner
                .tick_partitions(&mut scratch)
                .await
                .is_none()
        );
    }
    assert!(candidate_consensus().is_normal());
    assert!(candidate_consensus().is_primary());
    assert_eq!(candidate_consensus().view(), HEADLESS_NEXT_VIEW);
    backup
        .owner
        .on_message(candidate.take(HEADLESS_BACKUP, Command::StartView))
        .await;
    assert!(backup_consensus().is_normal());
    assert_eq!(backup_consensus().view(), HEADLESS_NEXT_VIEW);
}

/// `backup` persists the view that it joined while the superblock write is
/// held: `started` fires once the write starts, and `release` lets it end.
/// The votes of `backup` to [`HEADLESS_CANDIDATE`] must wait for that write.
async fn vote_after_held_persist(
    backup: &HeadlessReplica,
    mut started: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    scratch: &mut Vec<IggyNamespace>,
) {
    let backup_voted = || {
        [Command::StartViewChange, Command::DoViewChange]
            .into_iter()
            .all(|command| backup.sent_to(HEADLESS_CANDIDATE, command, HEADLESS_NEXT_VIEW))
    };
    let persisting = async {
        while started.try_recv().unwrap().is_none() {
            backup.step(scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(persisting))
        .await
        .expect("the backup must persist the view once its WAL certifies the view it proved");
    assert!(
        !backup_voted(),
        "the votes must wait for the superblock write"
    );
    release.send(()).unwrap();
    let votes = async {
        while !backup_voted() {
            backup.step(scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(votes))
        .await
        .expect("the backup must vote once its superblock write completes");
}

/// A backup proves its adopted log through a repair while its WAL still
/// certifies the view it replicated in. The next view change reaches it before
/// any persist sweep certifies the proven view, and that view's primary is down.
#[compio::test]
async fn given_settled_view_proof_when_start_view_change_precedes_wal_certification_should_elect_primary()
 {
    const LOCAL_HEAD: u64 = 1;
    const HEAD: u64 = 2;
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&Rc::new(IggyMessageBus::new(0)), namespace, HEAD).await;
    let local = usize::try_from(LOCAL_HEAD).unwrap();
    let backup = Box::pin(HeadlessReplica::journaled(
        HEADLESS_BACKUP,
        namespace,
        &prepares[..local],
        Some((directory.path(), &store)),
    ))
    .await;
    let candidate = Box::pin(HeadlessReplica::journaled(
        HEADLESS_CANDIDATE,
        namespace,
        &prepares,
        None,
    ))
    .await;
    let start_view = start_view_suffix(
        namespace,
        HEADLESS_VIEW,
        HEAD,
        0,
        &[*prepares.last().unwrap().header()],
    );
    for replica in [&backup, &candidate] {
        replica.owner.on_start_view(start_view.clone()).await;
    }
    assert!(
        !candidate
            .partition(namespace)
            .consensus()
            .view_log_unproven()
    );
    assert!(backup.partition(namespace).consensus().view_log_unproven());

    backup
        .owner
        .on_repair_prepare(as_repair_prepare(prepares[local].clone()))
        .await;
    elect_beside_proven_backup(namespace, &backup, &candidate, &store).await;
}

/// A backup adopts a view whose log ends below an op it held. Dropping that op
/// proves the adopted log with no repair frame, so no frame moves the chain
/// anchor off the dropped op. The next view change reaches the backup before
/// any prepare of the adopted view.
#[compio::test]
async fn given_adopted_head_below_held_op_when_start_view_change_precedes_any_prepare_should_elect_primary()
 {
    Box::pin(elect_after_dropping_held_op(false)).await;
}

/// As above, but the adopted head is the commit point. A segment holds it, so
/// the resident headers no longer do.
#[compio::test]
async fn given_evicted_commit_point_below_held_op_when_start_view_change_precedes_any_prepare_should_elect_primary()
 {
    Box::pin(elect_after_dropping_held_op(true)).await;
}

/// If `head_committed`, the adopted head is also the commit point, and the
/// backup holds it only in the repair ring.
async fn elect_after_dropping_held_op(head_committed: bool) {
    const ADOPTED_HEAD: u64 = 1;
    const HELD_HEAD: u64 = ADOPTED_HEAD + 1;
    let commit = if head_committed { ADOPTED_HEAD } else { 0 };
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&Rc::new(IggyMessageBus::new(0)), namespace, HELD_HEAD).await;
    let adopted = usize::try_from(ADOPTED_HEAD).unwrap();
    let backup = Box::pin(HeadlessReplica::journaled(
        HEADLESS_BACKUP,
        namespace,
        &prepares,
        Some((directory.path(), &store)),
    ))
    .await;
    assert_eq!(
        backup.partition(namespace).log.journal().inner.last_op(),
        Some(HELD_HEAD)
    );
    let candidate = Box::pin(HeadlessReplica::journaled(
        HEADLESS_CANDIDATE,
        namespace,
        &prepares[..adopted],
        None,
    ))
    .await;
    if head_committed {
        for replica in [&backup, &candidate] {
            replica
                .partition(namespace)
                .consensus()
                .restore_commit_state(commit, commit);
        }
        let journal = &backup.partition(namespace).log.journal().inner;
        journal.evict_prefix(adopted);
        assert_eq!(journal.resident_entries().len(), prepares.len() - adopted);
        assert!(journal.header_by_op(ADOPTED_HEAD).is_none());
        assert!(journal.repair_header(ADOPTED_HEAD).is_some());
    }
    let start_view = start_view_suffix(
        namespace,
        HEADLESS_VIEW,
        ADOPTED_HEAD,
        commit,
        &[*prepares[adopted - 1].header()],
    );
    for replica in [&backup, &candidate] {
        replica.owner.on_start_view(start_view.clone()).await;
    }
    // The adoption leaves the drop of the held op to the IO lane, and the
    // backup runs nothing once its proof settles.
    let mut scratch = Vec::new();
    let settling = async {
        while backup.partition(namespace).consensus().view_log_unproven() {
            backup.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(settling))
        .await
        .expect("dropping the held op must prove the adopted log");
    let partition = backup.partition(namespace);
    assert!(partition.repair().is_none());
    assert_eq!(
        partition.log.journal().inner.last_op(),
        (!head_committed).then_some(ADOPTED_HEAD)
    );
    assert_eq!(
        partition.consensus().sequencer().current_sequence(),
        ADOPTED_HEAD
    );
    elect_beside_proven_backup(namespace, &backup, &candidate, &store).await;
}

/// The candidate becomes the [`HEADLESS_NEXT_VIEW`] primary-elect beside the
/// backup. It truncates the op that the merged log replaces, which clears the
/// WAL certificate of the view it replicated in, and proves the merge through
/// a repair. Returns the backup and the elect, whose view has not started.
async fn elect_with_settled_merge(
    namespace: IggyNamespace,
    directory: &Path,
    store: &Rc<HeldSuperblock>,
) -> (HeadlessReplica, HeadlessReplica) {
    const HEAD: u64 = 2;
    let prepares = primary_prepares(&Rc::new(IggyMessageBus::new(0)), namespace, HEAD).await;
    let prefix = usize::try_from(HEAD - 1).unwrap();
    // The primary of both views prepared op 2 in the elect's view, lost it,
    // and prepared another op 2 in the adopted view.
    let merged = prepared_again(&prepares[prefix]);
    let backup = Box::pin(HeadlessReplica::journaled(
        HEADLESS_BACKUP,
        namespace,
        &prepares[..prefix],
        None,
    ))
    .await;
    let elect = Box::pin(HeadlessReplica::journaled(
        HEADLESS_CANDIDATE,
        namespace,
        &prepares,
        Some((directory, store)),
    ))
    .await;
    backup
        .owner
        .on_start_view(start_view_suffix(
            namespace,
            HEADLESS_VIEW,
            HEAD,
            0,
            &[*merged.header()],
        ))
        .await;
    backup
        .owner
        .on_repair_prepare(as_repair_prepare(merged.clone()))
        .await;
    let backup_consensus = || backup.partition(namespace).consensus();
    let elect_partition = || elect.partition(namespace);
    assert!(backup_consensus().is_normal());
    assert!(!backup_consensus().view_log_unproven());
    assert_eq!(elect_partition().log.journal().inner.last_op(), Some(HEAD));

    // The heartbeat timeout of the backup votes to leave the view. The elect
    // never left `REPAIR_VIEW`, so that vote is more than one view ahead of it,
    // and the elect joins it.
    let mut scratch = Vec::new();
    for _ in 0..2 * TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        if backup.sent_to(
            HEADLESS_CANDIDATE,
            Command::StartViewChange,
            HEADLESS_NEXT_VIEW,
        ) {
            break;
        }
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
    }
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    let announced = async {
        while !elect.sent_to(
            HEADLESS_BACKUP,
            Command::StartViewChange,
            HEADLESS_NEXT_VIEW,
        ) {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(announced))
        .await
        .expect("the elect must announce the view change");
    backup
        .owner
        .on_message(elect.take(HEADLESS_BACKUP, Command::StartViewChange))
        .await;
    assert_eq!(backup_consensus().view(), HEADLESS_NEXT_VIEW);
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::DoViewChange))
        .await;
    assert!(elect_partition().consensus().is_primary_elect());
    // The IO lane truncates the replaced op, then the elect fetches the merged one.
    let truncating = async {
        while elect_partition().repair().is_none() {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(truncating))
        .await
        .expect("the elect must truncate the replaced op and fetch the merged one");
    assert_eq!(
        elect_partition().log.journal().inner.last_op(),
        Some(HEAD - 1)
    );
    elect
        .owner
        .on_repair_prepare(as_repair_prepare(merged))
        .await;
    assert!(!elect_partition().consensus().view_log_unproven());
    assert!(elect_partition().consensus().is_primary_elect());
    assert_eq!(elect_partition().consensus().log_view(), REPAIR_VIEW);
    (backup, elect)
}

/// `prepare` as its primary prepared it again in [`HEADLESS_VIEW`], with the
/// next request.
fn prepared_again(prepare: &Message<PrepareHeader>) -> Message<PrepareHeader> {
    prepare
        .clone()
        .transmute_header(|previous, header: &mut PrepareHeader| {
            *header = previous;
            header.view = HEADLESS_VIEW;
            header.request += 1;
            header.checksum = header.identity_checksum();
        })
}

/// A primary-elect truncates the op that the merged log replaces and proves the
/// merge through a repair. Its `log_view` names the view it replicated in until
/// the view starts, so its WAL must not certify that view over the merged
/// journal in between.
#[compio::test]
async fn given_a_settled_merge_when_the_elect_persists_before_the_view_starts_should_not_certify_its_old_log_view()
 {
    // Persist calls between the settled proof and the view start, one tick
    // apart. The WAL task publishes a queued certificate within the first few.
    const WINDOW_ROUNDS: usize = 20;
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    let (backup, elect) = Box::pin(elect_with_settled_merge(
        namespace,
        directory.path(),
        &store,
    ))
    .await;
    let backup_consensus = || backup.partition(namespace).consensus();
    let elect_partition = || elect.partition(namespace);
    let mut scratch = Vec::new();

    // The next tick sweep starts the view. Until then the journal is the
    // merged log while `log_view` still names the elect's own view.
    for _ in 0..WINDOW_ROUNDS {
        assert!(
            !elect_partition().persist_superblock_if_needed().await,
            "the WAL must not certify view {REPAIR_VIEW} over the merged log"
        );
        compio::time::sleep(crate::CONSENSUS_TICK_INTERVAL).await;
    }
    let started = async {
        while !elect.sent_to(HEADLESS_BACKUP, Command::StartView, HEADLESS_NEXT_VIEW) {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(started))
        .await
        .expect("the elect must start the view once its WAL certifies it");
    assert!(elect_partition().consensus().is_primary());
    assert_eq!(elect_partition().consensus().log_view(), HEADLESS_NEXT_VIEW);
    backup
        .owner
        .on_message(elect.take(HEADLESS_BACKUP, Command::StartView))
        .await;
    assert!(backup_consensus().is_normal());
    assert_eq!(backup_consensus().view(), HEADLESS_NEXT_VIEW);
}

/// As above, but the backup's view change supersedes the elect before its view
/// starts. The third replica is down, so the new view needs the elect's votes,
/// and those wait for a superblock write.
#[compio::test]
async fn given_a_settled_merge_when_a_view_change_supersedes_the_elect_should_vote_and_elect_a_primary()
 {
    const SUPERSEDING_VIEW: u32 = HEADLESS_NEXT_VIEW + 1;
    const SUPERSEDING_PRIMARY: u8 = HEADLESS_BACKUP;
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    assert_eq!(
        u32::from(SUPERSEDING_PRIMARY),
        SUPERSEDING_VIEW % u32::from(HEADLESS_REPLICAS)
    );
    let (backup, elect) = Box::pin(elect_with_settled_merge(
        namespace,
        directory.path(),
        &store,
    ))
    .await;
    let backup_consensus = || backup.partition(namespace).consensus();
    let elect_consensus = || elect.partition(namespace).consensus();
    // What the first refresh after the settled proof snapshots.
    crate::refresh_partition_dvc_suffix(elect.partition(namespace));
    let settled = elect_consensus().local_dvc_suffix();

    // Only the backup ticks: its status timeout votes to supersede the elect,
    // which runs nothing after its proof settled. The elect joins that vote
    // from its view change.
    let mut scratch = Vec::new();
    for _ in 0..2 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        if backup.sent_to(
            HEADLESS_CANDIDATE,
            Command::StartViewChange,
            SUPERSEDING_VIEW,
        ) {
            break;
        }
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
    }
    // `take` returns the first match, so drop the frames of earlier views, the
    // backup's retransmits among them.
    for replica in [&backup, &elect] {
        replica
            .sent
            .borrow_mut()
            .retain(|(_, frame)| frame.header().view == SUPERSEDING_VIEW);
    }
    assert!(elect_consensus().view_log_merged());
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    assert_eq!(elect_consensus().view(), SUPERSEDING_VIEW);

    let voted = async {
        while ![Command::StartViewChange, Command::DoViewChange]
            .into_iter()
            .all(|command| elect.sent_to(SUPERSEDING_PRIMARY, command, SUPERSEDING_VIEW))
        {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(voted))
        .await
        .expect("the superseded elect must persist the view and vote in it");
    let MessageBag::DoViewChange(vote) = elect.take(SUPERSEDING_PRIMARY, Command::DoViewChange)
    else {
        unreachable!("take returns the command it was asked for");
    };
    let header = *vote.header();
    assert_eq!(
        header.log_view, REPAIR_VIEW,
        "the merge never started, so the elect claims the view it replicated in"
    );
    assert_eq!(
        (header.commit, header.nack_bitset, header.present_bitset),
        (0, 0, 0),
        "nothing is committed, and an unproven journal neither offers nor nacks an uncommitted op"
    );
    let suffix = consensus::dvc_suffix_decode(
        vote.body(),
        header.op,
        header.nack_bitset,
        header.present_bitset,
    )
    .unwrap();
    assert!(
        !suffix.is_empty(),
        "the vote must carry the snapshot taken before the view change"
    );
    assert_eq!(
        (suffix.headers(), header.nack_bitset, header.present_bitset),
        (
            settled.headers(),
            settled.nack_bitset(),
            settled.present_bitset()
        ),
        "the superseding handler must vote with the snapshot of the settled proof"
    );

    backup
        .owner
        .on_message(elect.take(SUPERSEDING_PRIMARY, Command::StartViewChange))
        .await;
    assert_eq!(backup_consensus().view(), SUPERSEDING_VIEW);
    backup
        .owner
        .on_message(MessageBag::DoViewChange(vote))
        .await;
    for _ in 0..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        if backup_consensus().is_normal() {
            break;
        }
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
    }
    assert!(backup_consensus().is_normal());
    assert!(backup_consensus().is_primary());
    assert_eq!(backup_consensus().view(), SUPERSEDING_VIEW);
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartView))
        .await;
    assert!(elect_consensus().is_normal());
    assert_eq!(elect_consensus().view(), SUPERSEDING_VIEW);
}

/// As above, but the elect adopted the view of the third replica, which goes
/// silent after it prepares one more op. The third replica still votes for the
/// next view with that op, then goes down. The merge truncates nothing, so the
/// elect's WAL still certifies its `log_view`, and the backup's `log_view` is
/// below it. Only the elect's journal then holds every op, so it must stay
/// proven and offer them.
#[compio::test]
async fn given_a_settled_merge_that_kept_the_wal_certificate_when_a_lagging_backup_supersedes_the_elect_should_elect_the_backup_from_the_merged_log()
 {
    const HEAD: u64 = 3;
    const SUPERSEDING_VIEW: u32 = HEADLESS_NEXT_VIEW + 1;
    const SUPERSEDING_PRIMARY: u8 = HEADLESS_BACKUP;
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&Rc::new(IggyMessageBus::new(0)), namespace, HEAD).await;
    let adopted = usize::try_from(HEAD - 1).unwrap();
    // The primary prepared the last op after it started the adopted view.
    let lagged =
        prepares[adopted]
            .clone()
            .transmute_header(|previous, header: &mut PrepareHeader| {
                *header = previous;
                header.view = HEADLESS_VIEW;
                header.checksum = header.identity_checksum();
            });
    let backup = Box::pin(HeadlessReplica::journaled(
        HEADLESS_BACKUP,
        namespace,
        &prepares[..1],
        None,
    ))
    .await;
    let elect = Box::pin(HeadlessReplica::journaled(
        HEADLESS_CANDIDATE,
        namespace,
        &prepares[..adopted],
        Some((directory.path(), &store)),
    ))
    .await;
    let backup_consensus = || backup.partition(namespace).consensus();
    let elect_partition = || elect.partition(namespace);
    let elect_consensus = || elect.partition(namespace).consensus();
    elect
        .owner
        .on_start_view(start_view_suffix(
            namespace,
            HEADLESS_VIEW,
            HEAD - 1,
            0,
            &[*prepares[adopted - 1].header()],
        ))
        .await;
    assert!(!elect_consensus().view_log_unproven());
    assert_eq!(elect_consensus().log_view(), HEADLESS_VIEW);

    let mut scratch = Vec::new();
    let certified = async {
        while !elect_partition().wal_keeps_log_view() {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(certified))
        .await
        .expect("the elect's WAL must certify the view it adopted");
    // The third replica goes silent, so the heartbeat timeout of the elect votes
    // to leave the view.
    for _ in 0..TimeoutManager::NORMAL_HEARTBEAT_TICKS {
        assert!(elect.owner.tick_partitions(&mut scratch).await.is_none());
    }
    let voted = async {
        while !elect.sent_to(
            HEADLESS_BACKUP,
            Command::StartViewChange,
            HEADLESS_NEXT_VIEW,
        ) {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(voted))
        .await
        .expect("the elect must vote to leave the view");
    // The backup never left `REPAIR_VIEW`, so that vote is more than one view
    // ahead of it, and the backup joins it.
    backup
        .owner
        .on_message(elect.take(HEADLESS_BACKUP, Command::StartViewChange))
        .await;
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    assert_eq!(elect_consensus().view(), HEADLESS_NEXT_VIEW);
    let announced = async {
        while !elect.sent_to(
            HEADLESS_BACKUP,
            Command::StartViewChange,
            HEADLESS_NEXT_VIEW,
        ) {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(announced))
        .await
        .expect("the elect must announce the view change");
    // The backup's own DoViewChange never arrives, so the quorum is the elect's
    // and the third replica's, which offers a body for every op.
    let third_replica = DvcSuffix::new(
        [&lagged, &prepares[1], &prepares[0]]
            .map(|prepare| *prepare.header())
            .to_vec(),
        0,
        (1 << HEAD) - 1,
    );
    elect
        .owner
        .on_message(MessageBag::DoViewChange(do_view_change_suffix(
            namespace,
            HEADLESS_PRIMARY,
            HEADLESS_NEXT_VIEW,
            HEADLESS_VIEW,
            HEAD,
            &third_replica,
        )))
        .await;
    assert!(elect_consensus().is_primary_elect());
    let fetching = async {
        while elect_partition().repair().is_none() {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(fetching))
        .await
        .expect("the elect must fetch the op it lacks");
    assert_eq!(
        elect_partition().log.journal().inner.last_op(),
        Some(HEAD - 1),
        "the elect holds a prefix of the merged log, so nothing truncates"
    );
    elect
        .owner
        .on_repair_prepare(as_repair_prepare(lagged.clone()))
        .await;
    assert!(!elect_consensus().view_log_unproven());
    assert!(elect_consensus().is_primary_elect());
    assert!(elect_partition().wal_keeps_log_view());

    // Only the backup ticks: its status timeout votes to supersede the elect,
    // which runs nothing after its proof settled. The elect joins that vote
    // from its view change.
    for _ in 0..2 * TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        if backup.sent_to(
            HEADLESS_CANDIDATE,
            Command::StartViewChange,
            SUPERSEDING_VIEW,
        ) {
            break;
        }
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
    }
    for replica in [&backup, &elect] {
        replica
            .sent
            .borrow_mut()
            .retain(|(_, frame)| frame.header().view == SUPERSEDING_VIEW);
    }
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartViewChange))
        .await;
    let voted = async {
        while ![Command::StartViewChange, Command::DoViewChange]
            .into_iter()
            .all(|command| elect.sent_to(SUPERSEDING_PRIMARY, command, SUPERSEDING_VIEW))
        {
            elect.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(voted))
        .await
        .expect("the superseded elect must vote");
    let MessageBag::DoViewChange(vote) = elect.take(SUPERSEDING_PRIMARY, Command::DoViewChange)
    else {
        unreachable!("take returns the command it was asked for");
    };
    assert!(
        backup_consensus().log_view() < vote.header().log_view,
        "no copy the backup holds can stand in for the elect's"
    );
    backup
        .owner
        .on_message(elect.take(SUPERSEDING_PRIMARY, Command::StartViewChange))
        .await;
    assert_eq!(backup_consensus().view(), SUPERSEDING_VIEW);
    backup
        .owner
        .on_message(MessageBag::DoViewChange(vote))
        .await;

    let merging = async {
        while backup.partition(namespace).repair().is_none() {
            backup.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(merging))
        .await
        .expect("the backup must merge the elect's log and fetch the ops it lacks");
    for prepare in [&prepares[1], &lagged] {
        backup
            .owner
            .on_repair_prepare(as_repair_prepare(prepare.clone()))
            .await;
    }
    for _ in 0..TimeoutManager::VIEW_CHANGE_STATUS_TICKS {
        if backup_consensus().is_normal() {
            break;
        }
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
    }
    assert!(backup_consensus().is_normal());
    assert!(backup_consensus().is_primary());
    assert_eq!(backup_consensus().view(), SUPERSEDING_VIEW);
    elect
        .owner
        .on_message(backup.take(HEADLESS_CANDIDATE, Command::StartView))
        .await;
    assert!(elect_consensus().is_normal());
    assert_eq!(elect_consensus().view(), SUPERSEDING_VIEW);
}

/// The walk refuses an unproven view log, so a resident op after
/// `commit_min` cannot move a group whose proof waits on a missing body.
/// When the session ceiling refuses the arm at `StartView` adoption, the
/// gap detector is the only site left to fetch that body.
#[compio::test]
async fn given_a_proof_waiting_above_a_resident_next_op_when_the_edge_arm_is_refused_should_arm_from_the_tick()
 {
    const APPLIED: u64 = 2;
    const LOCAL_HEAD: u64 = 4;
    const NEW_HEAD: u64 = 8;
    const NEW_VIEW: u32 = 3;
    const NEW_PRIMARY: u8 = 0;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, NEW_HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares.iter().take(usize::try_from(LOCAL_HEAD).unwrap()) {
        partition.on_replicate(prepare.clone()).await;
    }
    partition.consensus().advance_commit_max(APPLIED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    // Other groups hold every session slot when the view change lands.
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX);

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            NEW_HEAD,
            NEW_HEAD,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    let proof_op = {
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(
            partition.repair().is_none(),
            "the ceiling must refuse the edge arm"
        );
        assert_eq!(partition.consensus().commit_min(), APPLIED);
        assert!(partition.log.journal().inner.holds_op(APPLIED + 1));
        let proof_op = partition.consensus().view_log_repair_op().unwrap();
        assert!(!partition.log.journal().inner.holds_op(proof_op));
        proof_op
    };

    let mut expected = vec![(None, None); REPAIR_GAP_DEBOUNCE_TICKS_MIN as usize - 1];
    expected.push((Some(NEW_PRIMARY), None));
    let observed = stall_rounds(&owner, namespace, expected.len()).await;

    assert_eq!(
        observed, expected,
        "the detector must arm once its debounce runs out"
    );
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(
        partition.repair().map(|session| session.from_op),
        Some(proof_op)
    );
}

/// Host at `namespace` a backup of [`REPAIR_VIEW`] that applied `prepares`.
async fn host_applied_backup(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    prepares: &[Message<PrepareHeader>],
) {
    let mut partition = repairing_replica(bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares {
        partition.on_replicate(prepare.clone()).await;
    }
    let applied = u64::try_from(prepares.len()).unwrap();
    partition.consensus().advance_commit_max(applied);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(partition.consensus().commit_min(), applied);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
}

#[compio::test]
async fn given_a_start_view_that_contradicts_an_applied_op_when_adopting_should_refuse_it() {
    const APPLIED: u64 = 2;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, APPLIED).await;
    host_applied_backup(&owner, &bus, namespace, &prepares).await;
    let mut forged = *prepares.last().unwrap().header();
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            APPLIED,
            APPLIED,
            &[forged],
        ))
        .await;

    // The refusal also fences the partition for resync, behind the tombstone.
    let partition = owner.plane.partitions().get_io_owner(&namespace).unwrap();
    assert_eq!(
        partition.consensus().view(),
        REPAIR_VIEW,
        "a log naming another prepare at applied op {APPLIED} must be refused, not adopted"
    );
    assert_eq!(partition.consensus().applied_log_contradictions(), 1);
}

#[compio::test]
async fn given_a_refused_contradicting_start_view_when_ticking_should_export_it_once() {
    const APPLIED: u64 = 2;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, APPLIED).await;
    host_applied_backup(&owner, &bus, namespace, &prepares).await;
    let mut forged = *prepares.last().unwrap().header();
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();
    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            APPLIED,
            APPLIED,
            &[forged],
        ))
        .await;

    for _ in 0..2 {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }

    assert_eq!(
        owner.metrics.partition_applied_log_contradictions_value(),
        1
    );
    let partition = owner.plane.partitions().get_io_owner(&namespace).unwrap();
    assert_eq!(
        partition.consensus().applied_log_contradictions(),
        1,
        "the export must leave the total for the simulator invariants"
    );
}

#[compio::test]
async fn given_a_start_view_contradicting_an_evicted_applied_op_when_refused_should_fence_the_partition_for_resync()
 {
    const APPLIED: u64 = 2;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, APPLIED).await;
    host_applied_backup(&owner, &bus, namespace, &prepares).await;
    {
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        let journal = &partition.log.journal().inner;
        journal.evict_prefix(usize::try_from(APPLIED).unwrap());
        assert!(journal.header_by_op(APPLIED).is_none());
        assert!(partition.wal_checksum(APPLIED).is_none());
        assert!(partition.applied_header(APPLIED).is_some());
    }
    let mut forged = *prepares.last().unwrap().header();
    forged.timestamp += 1;
    forged.checksum = forged.identity_checksum();

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            APPLIED,
            APPLIED,
            &[forged],
        ))
        .await;

    let partitions = owner.plane.partitions();
    assert!(
        partitions.is_tombstoned(&namespace),
        "an op only the repair ring still holds must fence the partition it refused on"
    );
    assert_eq!(owner.metrics.partition_applied_divergences_value(), 1);
    assert_eq!(
        partitions
            .get_io_owner(&namespace)
            .unwrap()
            .consensus()
            .view(),
        REPAIR_VIEW
    );
}

#[compio::test]
async fn given_a_refused_contradicting_metadata_log_when_ticking_should_export_it_once() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.init();
    owner.plane.inner_mut().0 = IggyMetadata::new(
        Some(consensus),
        None,
        None,
        None,
        IoTestMetadata::new((
            UsersInner::new().into(),
            (StreamsInner::default().into(), ()),
        )),
        None,
    );
    let announced = PrepareHeader {
        checksum: 1,
        ..PrepareHeader::default()
    };
    let consensus = owner.plane.inner().0.consensus.as_ref().unwrap();
    assert!(consensus.contradicts_applied_log(
        consensus::PlaneKind::Metadata,
        consensus::ContradictionSource::StartView,
        1,
        [&announced],
        |_| Some(PrepareHeader {
            checksum: 2,
            ..announced
        }),
    ));

    for _ in 0..2 {
        owner.tick_metadata().await;
    }

    assert_eq!(owner.metrics.metadata_applied_log_contradictions_value(), 1);
    assert_eq!(
        owner
            .plane
            .inner()
            .0
            .consensus
            .as_ref()
            .unwrap()
            .applied_log_contradictions(),
        1
    );
}

#[compio::test]
async fn given_a_start_view_that_matches_the_applied_ops_when_adopting_should_adopt_it() {
    const APPLIED: u64 = 2;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, APPLIED).await;
    host_applied_backup(&owner, &bus, namespace, &prepares).await;

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            APPLIED,
            APPLIED,
            &[*prepares.last().unwrap().header()],
        ))
        .await;

    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().view(), NEW_VIEW);
    assert!(!partition.consensus().view_log_unproven());
    assert_eq!(partition.consensus().applied_log_contradictions(), 0);
}

#[compio::test]
async fn given_a_divergent_entry_when_removal_is_deferred_should_keep_the_canonical_tail() {
    const APPLIED: u64 = 2;
    const DIVERGENT: u64 = 3;
    const HEAD: u64 = 4;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in &prepares {
        partition.on_replicate(prepare.clone()).await;
    }
    partition.consensus().advance_commit_max(APPLIED);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    partition
        .log
        .journal()
        .inner
        .remove_range(DIVERGENT..=DIVERGENT)
        .await
        .unwrap();
    let divergent = prepares[usize::try_from(DIVERGENT - 1).unwrap()]
        .clone()
        .transmute_header(|previous, header: &mut PrepareHeader| {
            *header = previous;
            header.client += 1;
            header.checksum = header.identity_checksum();
        });
    partition
        .log
        .journal()
        .inner
        .append(divergent.into_frozen())
        .await
        .unwrap();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, partition);
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            HEAD,
            HEAD,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .view_truncation_pending()
    );
    for _ in 0..crate::router::COOPERATIVE_EVENT_BUDGET {
        owner.service_partition_io().await;
        if !partitions
            .get_by_ns(&namespace)
            .unwrap()
            .view_truncation_pending()
        {
            break;
        }
    }
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(!partition.view_truncation_pending());
    assert!(partition.consensus().view_log_unproven());
    assert_eq!(partition.consensus().commit_min(), APPLIED);
    assert!(!partition.log.journal().inner.holds_op(DIVERGENT));
    assert_eq!(
        partition.log.journal().inner.header_by_op(HEAD),
        Some(*prepares.last().unwrap().header())
    );

    let repaired = prepares[usize::try_from(DIVERGENT - 1).unwrap()]
        .clone()
        .transmute_header(
            |header, repaired: &mut iggy_binary_protocol::RepairPrepareHeader| {
                repaired.0 = header;
                repaired.0.command = Command::RepairPrepare;
            },
        );
    owner.on_repair_prepare(repaired).await;
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    assert!(!partition.consensus().view_log_unproven());
    partition.commit_journal(partitions.config()).await;
    assert_eq!(partition.consensus().commit_min(), HEAD);
}

#[compio::test]
async fn given_a_divergent_partition_run_when_reconciling_should_remove_it_at_once() {
    const APPLIED: u64 = 2;
    const FIRST: u64 = APPLIED + 1;
    const DIVERGENT: u64 = 32;
    const LAST: u64 = FIRST + DIVERGENT - 1;
    const HEAD: u64 = LAST + 3;
    const NEW_VIEW: u32 = 3;
    for deferred in [true, false] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, HEAD).await;
        let canonical: Vec<_> = prepares
            .iter()
            .rev()
            .take(usize::try_from(HEAD - APPLIED).unwrap())
            .map(|prepare| *prepare.header())
            .collect();
        let view = || start_view_suffix(namespace, NEW_VIEW, HEAD, HEAD, &canonical);
        install_divergent_backup(&owner, &bus, namespace, &prepares, APPLIED, FIRST..=LAST).await;
        let partitions = owner.plane.partitions();
        if deferred {
            partitions.set_io_notifier(
                owner.partition_io.notifier(),
                owner.partition_io.limits.bytes_max(),
            );
        }
        owner.on_start_view(view()).await;

        assert_eq!(
            settle_view_truncation(&owner, namespace, FIRST..=LAST).await,
            usize::from(deferred),
            "one transition truncates the whole proven run"
        );
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        assert!(partition.consensus().view_log_unproven());
        assert_eq!(
            partition.consensus().view_log_repair_op(),
            Some(FIRST),
            "repair opens at the lowest removed op, so one window refetches the run"
        );
        partition.commit_journal(partitions.config()).await;
        assert_eq!(partition.consensus().commit_min(), APPLIED);
        let journal = &partition.log.journal().inner;
        for prepare in prepares.iter().skip(usize::try_from(APPLIED).unwrap()) {
            let op = prepare.header().op;
            if op <= LAST {
                assert!(!journal.holds_op(op), "divergent op {op} must go");
            } else {
                assert_eq!(
                    journal.header_by_op(op),
                    Some(*prepare.header()),
                    "canonical op {op} must stay"
                );
            }
        }
    }
}

#[compio::test]
async fn given_a_bridged_header_off_the_view_chain_when_reconciling_a_partition_should_fetch_its_op()
 {
    const APPLIED: u64 = 2;
    const HEAD: u64 = 8;
    const BRIDGED: u64 = 5;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let canonical: Vec<_> = prepares
        .iter()
        .rev()
        .take(usize::try_from(HEAD - APPLIED).unwrap())
        .map(|prepare| *prepare.header())
        .collect();
    install_divergent_backup(
        &owner,
        &bus,
        namespace,
        &prepares,
        APPLIED,
        BRIDGED..=BRIDGED,
    )
    .await;
    let partitions = owner.plane.partitions();
    partitions
        .get_by_ns(&namespace)
        .unwrap()
        .log
        .journal()
        .inner
        .remove_range(BRIDGED..=BRIDGED)
        .await
        .unwrap();
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );

    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            HEAD,
            HEAD,
            &off_chain_at(&canonical, BRIDGED),
        ))
        .await;

    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(
        !partition.view_truncation_pending(),
        "op {BRIDGED} is not held, so a truncation there removes nothing and the next \
         proof defers it again"
    );
    assert!(partition.consensus().view_log_unproven());
    assert_eq!(
        partition.consensus().view_log_repair_op(),
        Some(BRIDGED),
        "the op under the off-chain header is a gap to fetch"
    );
    let journal = &partition.log.journal().inner;
    for prepare in prepares.iter().skip(usize::try_from(APPLIED).unwrap()) {
        let op = prepare.header().op;
        assert_eq!(
            journal.header_by_op(op),
            (op != BRIDGED).then_some(*prepare.header()),
            "op {op}: the canonical tail and the unproven entries below the gap stay"
        );
    }
}

/// Service the I/O lane until the view truncation settles, and count the steps
/// that removed part of `divergent`.
async fn settle_view_truncation(
    owner: &IoTestShard,
    namespace: IggyNamespace,
    divergent: RangeInclusive<u64>,
) -> usize {
    let partitions = owner.plane.partitions();
    let pending = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .view_truncation_pending()
    };
    let held = || {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        divergent
            .clone()
            .filter(|op| partition.log.journal().inner.holds_op(*op))
            .count()
    };
    let mut still_held = held();
    let mut truncations = 0;
    for _ in 0..crate::router::COOPERATIVE_EVENT_BUDGET {
        if !pending() {
            break;
        }
        owner.service_partition_io().await;
        let now_held = held();
        if now_held < still_held {
            truncations += 1;
            still_held = now_held;
        }
    }
    assert!(!pending(), "the view truncation never settled");
    truncations
}

/// Install a backup that journaled `prepares`, applied through `applied`, and
/// holds a stale copy of every op in `divergent`. It inherits the I/O lane only
/// once the test set one.
async fn install_divergent_backup(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    prepares: &[Message<PrepareHeader>],
    applied: u64,
    divergent: RangeInclusive<u64>,
) {
    let mut partition = repairing_replica(bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares {
        partition.on_replicate(prepare.clone()).await;
    }
    partition.consensus().advance_commit_max(applied);
    partition
        .commit_journal(owner.plane.partitions().config())
        .await;
    let journal = &partition.log.journal().inner;
    journal.remove_range(divergent.clone()).await.unwrap();
    for prepare in prepares
        .iter()
        .filter(|prepare| divergent.contains(&prepare.header().op))
    {
        let stale = prepare
            .clone()
            .transmute_header(|previous, header: &mut PrepareHeader| {
                *header = previous;
                header.client += 1;
                header.checksum = header.identity_checksum();
            });
        journal.append(stale.into_frozen()).await.unwrap();
    }
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, partition);
}

#[compio::test]
async fn given_deferred_view_truncation_when_resuming_should_settle_proof_only_after_success() {
    const APPLIED: u64 = 2;
    const LOCAL_HEAD: u64 = 6;
    const NEW_HEAD: u64 = 4;
    const NEW_VIEW: u32 = 3;
    for (truncate_fails, repair_fallback) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, LOCAL_HEAD).await;
        let mut partition =
            repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
        partition.set_repair(None);
        for prepare in prepares.iter().take(usize::try_from(LOCAL_HEAD).unwrap()) {
            partition.on_replicate(prepare.clone()).await;
        }
        partition.consensus().advance_commit_max(APPLIED);
        partition
            .commit_journal(owner.plane.partitions().config())
            .await;
        let partitions = owner.plane.partitions();
        partitions.remove(&namespace).unwrap();
        partitions.insert(namespace, partition);
        partitions.set_io_notifier(
            owner.partition_io.notifier(),
            owner.partition_io.limits.bytes_max(),
        );
        let view = start_view_suffix(
            namespace,
            NEW_VIEW,
            NEW_HEAD,
            NEW_HEAD,
            &[*prepares[usize::try_from(NEW_HEAD - 1).unwrap()].header()],
        );
        if repair_fallback {
            let partition = partitions.get_mut_by_ns(&namespace).unwrap();
            partition.consensus().handle_start_view(
                consensus::PlaneKind::Partitions,
                view.header(),
                view.body(),
            );
            assert!(
                !owner
                    .maybe_request_partition_repair(partition, REPAIR_PRIMARY)
                    .await
            );
        } else {
            owner.on_start_view(view).await;
        }
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        assert!(partition.view_truncation_pending());
        assert!(partition.consensus().view_log_unproven());
        if truncate_fails {
            partition.log.active_segment_mut().size = IggyByteSize::from(u64::MAX);
        }

        for _ in 0..crate::router::COOPERATIVE_EVENT_BUDGET {
            owner.service_partition_io().await;
            if !partitions
                .get_by_ns(&namespace)
                .unwrap()
                .view_truncation_pending()
            {
                break;
            }
        }

        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        assert!(!partition.view_truncation_pending());
        assert_eq!(partition.consensus().view_log_unproven(), truncate_fails);
        partition.commit_journal(partitions.config()).await;
        assert_eq!(
            partition.consensus().commit_min(),
            if truncate_fails { APPLIED } else { NEW_HEAD }
        );
        assert_eq!(
            partition.log.journal().inner.holds_op(NEW_HEAD + 1),
            truncate_fails
        );
    }
}

/// The primary of `CUT_VIEW` in a group of three.
const CUT_PRIMARY: u8 = 0;
const CUT_VIEW: u32 = 3;
const CUT_APPLIED: u64 = 2;
/// The head of the `StartView` of `CUT_VIEW`.
const CUT_HEAD: u64 = 4;
/// Op 5 sits above the head of the view and must go.
const CUT_LOCAL_HEAD: u64 = 5;

/// The `PrepareOk` frames a backup sends the primary of `CUT_VIEW` while it
/// adopts the view's `StartView` (head 4, commit 2) over a journal that holds
/// ops 1 to 5, with `applied` of them applied. With `deferred`, the partition
/// has an IO lane, so the cut of op 5 runs there.
async fn acks_after_adoption(deferred: bool, applied: u64) -> usize {
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent: TargetedFrames = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |target, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        captured.borrow_mut().push((target, message));
        Ok(())
    }));
    for peer in [CUT_PRIMARY, REPAIR_PRIMARY] {
        connect_replica_on(&bus, peer, 1);
    }
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, CUT_LOCAL_HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares
        .iter()
        .take(usize::try_from(CUT_LOCAL_HEAD).unwrap())
    {
        partition.on_replicate(prepare.clone()).await;
    }
    if applied > 0 {
        partition.consensus().advance_commit_max(applied);
        partition
            .commit_journal(owner.plane.partitions().config())
            .await;
    }
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, partition);
    if deferred {
        partitions.set_io_notifier(
            owner.partition_io.notifier(),
            owner.partition_io.limits.bytes_max(),
        );
    }
    sent.borrow_mut().clear();

    let suffix: Vec<PrepareHeader> = (CUT_APPLIED..=CUT_HEAD)
        .rev()
        .map(|op| *prepares[usize::try_from(op - 1).unwrap()].header())
        .collect();
    owner
        .on_start_view(start_view_suffix(
            namespace,
            CUT_VIEW,
            CUT_HEAD,
            CUT_APPLIED,
            &suffix,
        ))
        .await;
    let truncation_pending = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .view_truncation_pending()
    };
    assert_eq!(truncation_pending(), deferred);
    for _ in 0..crate::router::COOPERATIVE_EVENT_BUDGET {
        owner.service_partition_io().await;
        if !truncation_pending() {
            break;
        }
    }
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(!partition.view_truncation_pending());
    assert_eq!(partition.consensus().view(), CUT_VIEW);
    assert_eq!(partition.consensus().status(), consensus::Status::Normal);
    sent.borrow()
        .iter()
        .filter(|(target, message)| {
            *target == CUT_PRIMARY
                && message.header().command == Command::PrepareOk
                && message.header().view == CUT_VIEW
        })
        .count()
}

#[compio::test]
async fn given_an_in_place_view_truncation_when_adopting_should_ack_the_uncommitted_ops() {
    assert_eq!(Box::pin(acks_after_adoption(false, 0)).await, 2);
}

#[compio::test]
async fn given_an_applied_commit_point_when_the_cut_is_deferred_should_ack_the_uncommitted_ops() {
    assert_eq!(Box::pin(acks_after_adoption(true, CUT_APPLIED)).await, 2);
}

/// The adoption that finishes after a deferred cut owes the same
/// `PrepareOk`s as the in-place one.
#[compio::test]
async fn given_a_deferred_view_truncation_when_adoption_finishes_should_ack_the_uncommitted_ops() {
    assert_eq!(
        Box::pin(acks_after_adoption(true, 0)).await,
        2,
        "the backup adopted view {CUT_VIEW} after the deferred cut and withheld the PrepareOks \
         for ops 3 and 4"
    );
}

#[compio::test]
async fn given_commit_only_start_view_when_entries_are_acked_should_keep_the_running_suffix() {
    const FIRST_HEAD: u64 = 4;
    const NEW_HEAD: u64 = 5;
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, NEW_HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    partition.set_repair(None);
    for prepare in prepares.iter().take(usize::try_from(FIRST_HEAD).unwrap()) {
        partition.on_replicate(prepare.clone()).await;
    }
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    let suffix: Vec<_> = prepares[..usize::try_from(FIRST_HEAD).unwrap()]
        .iter()
        .rev()
        .map(|prepare| *prepare.header())
        .collect();
    owner
        .on_start_view(start_view_suffix(
            namespace, NEW_VIEW, FIRST_HEAD, 2, &suffix,
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    let prepare = prepares.last().unwrap().clone().transmute_header(
        |previous, header: &mut PrepareHeader| {
            *header = previous;
            header.view = NEW_VIEW;
            header.replica = 0;
            header.commit = 3;
            header.checksum = header.identity_checksum();
        },
    );
    partition.on_replicate(prepare.clone()).await;
    assert!(partition.log.journal().inner.holds_op(NEW_HEAD));
    owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            NEW_HEAD,
            FIRST_HEAD,
            &[*prepare.header()],
        ))
        .await;
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().commit_min(), FIRST_HEAD);
    assert!(partition.log.journal().inner.holds_op(NEW_HEAD));
}

#[compio::test]
async fn given_evicted_commit_backlog_when_adopting_start_view_should_preserve_the_ring_floor() {
    const COMMITTED: u64 = 3;
    const STAMPED: u64 = 5;
    const NEW_HEAD: u64 = 7;
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, NEW_HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    for prepare in prepares.iter().take(usize::try_from(STAMPED).unwrap()) {
        let prepare = if prepare.header().op == STAMPED {
            prepare
                .clone()
                .transmute_header(|previous, header: &mut PrepareHeader| {
                    *header = previous;
                    header.commit = STAMPED - 1;
                    header.checksum = header.identity_checksum();
                })
        } else {
            prepare.clone()
        };
        partition.on_replicate(prepare).await;
    }
    partition.consensus().advance_commit_max(COMMITTED);
    partition
        .log
        .journal()
        .inner
        .evict_prefix(usize::try_from(COMMITTED).unwrap());
    assert_eq!(partition.consensus().commit_min(), 0);
    let message = start_view_suffix(
        namespace,
        3,
        NEW_HEAD,
        NEW_HEAD,
        &[*prepares.last().unwrap().header()],
    );
    partition.consensus().handle_start_view(
        consensus::PlaneKind::Partitions,
        message.header(),
        &message.as_slice()[size_of::<StartViewHeader>()..],
    );
    let pending = partition.consensus().pending_view_log();
    assert_eq!(
        crate::partition_view_divergence_from(&partition, pending.as_ref()),
        None
    );
    assert!(
        partition
            .log
            .journal()
            .inner
            .repair_header(COMMITTED)
            .is_some()
    );
}

#[compio::test]
async fn given_a_held_commit_point_when_the_adopted_suffix_has_a_gap_should_offer_its_body_to_the_new_primary()
 {
    const COMMIT: u64 = 1;
    const HEAD: u64 = 3;
    const ADOPTED_VIEW: u32 = 3;
    const NEXT_VIEW: u32 = ADOPTED_VIEW + 1;
    for (announced_commit, same_entry) in [(0, true), (COMMIT, false), (COMMIT, true)] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = capture_sent_frames(&bus);
        for requester in [0, REPAIR_PRIMARY] {
            connect_replica_on(&bus, requester, 1);
        }
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, HEAD).await;
        let mut donor =
            repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
        donor.set_repair(None);
        donor.on_replicate(prepares[0].clone()).await;
        owner.plane.partitions().remove(&namespace).unwrap();
        owner.plane.partitions().insert(namespace, donor);
        let mut announced_entry = *prepares[0].header();
        if !same_entry {
            announced_entry.request_checksum ^= 1;
            announced_entry.checksum = announced_entry.identity_checksum();
        }
        let headers = [
            *prepares[2].header(),
            consensus::dvc_blank(2),
            announced_entry,
        ];
        owner
            .on_start_view(start_view_suffix(
                namespace,
                ADOPTED_VIEW,
                HEAD,
                announced_commit,
                &headers,
            ))
            .await;

        let donor = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        let consensus = donor.consensus();
        consensus.advance_commit_max(COMMIT);
        assert_eq!(consensus.commit_min(), 0);
        assert_eq!(
            consensus.adopted_view_vouches_for(prepares[0].header()),
            same_entry
        );
        assert!(!consensus.view_log_entry_proven(COMMIT));
        for voter in [0, REPAIR_PRIMARY] {
            owner
                .on_message(view_control_message(
                    namespace,
                    Command::StartViewChange,
                    NEXT_VIEW,
                    voter,
                ))
                .await;
        }
        assert_eq!(consensus.status(), consensus::Status::ViewChange);
        assert_eq!(consensus.primary_index(NEXT_VIEW), REPAIR_PRIMARY);
        let offers_body = announced_commit == COMMIT && same_entry;
        assert_eq!(
            voted_commit_point(&sent.borrow()),
            (announced_entry, offers_body)
        );
        for (requester, view) in [
            (REPAIR_PRIMARY, NEXT_VIEW),
            (0, NEXT_VIEW),
            (REPAIR_PRIMARY, ADOPTED_VIEW),
        ] {
            let request = repair_request(namespace, COMMIT, 1).transmute_header(
                |old, header: &mut RequestPreparesHeader| {
                    *header = old;
                    header.view = view;
                    header.replica = requester;
                    header.seal();
                },
            );
            sent.borrow_mut().clear();
            owner.on_request_prepares(&request).await;
            let served = sent_answers(&sent, &prepares);
            if offers_body && view == NEXT_VIEW && requester == REPAIR_PRIMARY {
                assert_eq!(
                    served,
                    [
                        (Command::RepairPrepare, COMMIT),
                        (Command::RepairDone, COMMIT)
                    ]
                );
            } else {
                assert!(
                    served.is_empty(),
                    "unexpected repair answer for replica {requester} in view {view}: {served:?}"
                );
            }
        }
    }
}

fn voted_commit_point(frames: &[Message<GenericHeader>]) -> (PrepareHeader, bool) {
    let vote = frames
        .iter()
        .find(|frame| frame.header().command == Command::DoViewChange)
        .expect("the backup sent its vote")
        .clone()
        .try_into_typed::<DoViewChangeHeader>()
        .unwrap();
    let header = vote.header();
    let suffix = consensus::dvc_suffix_decode(
        vote.body(),
        header.op,
        header.nack_bitset,
        header.present_bitset,
    )
    .unwrap();
    let slot = suffix.index_of(header.op, header.commit).unwrap();
    (
        *suffix.valid_header_at(slot).unwrap(),
        suffix.offers_body(slot),
    )
}
/// A backup whose WAL holds an op that an adopted view replaced keeps it until
/// the I/O lane cuts it. A persist sweep in between must not certify the WAL as
/// that view's log, or a crash would restore the replaced op as proven history
/// of the view.
#[compio::test]
async fn given_a_pending_view_truncation_when_persistence_sweeps_should_not_certify_the_adopted_view()
 {
    const APPLIED: u64 = 2;
    const HEAD: u64 = 3;
    /// Tick sweeps before the I/O lane runs, each with one tick of wall time
    /// for the WAL writer.
    const SWEEPS: usize = 4;
    let directory = tempfile::tempdir().unwrap();
    let store = Rc::new(HeldSuperblock {
        entered: RefCell::new(None),
        held: RefCell::new(None),
    });
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&Rc::new(IggyMessageBus::new(0)), namespace, HEAD).await;
    let backup = Box::pin(HeadlessReplica::journaled(
        HEADLESS_BACKUP,
        namespace,
        &prepares,
        Some((directory.path(), &store)),
    ))
    .await;
    let partitions = backup.owner.plane.partitions();
    let applied = partitions.get_mut_by_ns(&namespace).unwrap();
    applied.consensus().advance_commit_max(APPLIED);
    applied.commit_journal(partitions.config()).await;
    assert_eq!(applied.consensus().commit_min(), APPLIED);
    let head = prepares[usize::try_from(HEAD).unwrap() - 1].clone();
    let mut replaced = *head.header();
    replaced.client += 1;
    replaced.checksum = replaced.identity_checksum();
    backup
        .owner
        .on_start_view(start_view_suffix(
            namespace,
            HEADLESS_VIEW,
            HEAD,
            APPLIED,
            &[replaced],
        ))
        .await;
    let partition = || backup.partition(namespace);
    assert!(partition().view_truncation_pending());
    assert_eq!(partition().consensus().log_view(), HEADLESS_VIEW);

    let mut scratch = Vec::new();
    for _ in 0..SWEEPS {
        assert!(backup.owner.tick_partitions(&mut scratch).await.is_none());
        compio::time::sleep(crate::CONSENSUS_TICK_INTERVAL).await;
    }
    assert!(partition().view_truncation_pending());
    assert!(
        !partition().wal_keeps_log_view(),
        "the WAL certified view {HEADLESS_VIEW} over the op that the view replaced"
    );

    let certified = async {
        while partition().view_truncation_pending() {
            backup.step(&mut scratch).await;
        }
        let repaired = head.transmute_header(|_, header: &mut PrepareHeader| *header = replaced);
        backup
            .owner
            .on_repair_prepare(as_repair_prepare(repaired))
            .await;
        while !partition().wal_keeps_log_view() {
            backup.step(&mut scratch).await;
        }
    };
    compio::time::timeout(REPLY_DEADLINE, Box::pin(certified))
        .await
        .expect("the WAL must certify the view once its log is proven");
}

#[compio::test]
async fn given_pending_view_truncation_when_peer_requests_repair_should_not_serve_old_entries() {
    const HEAD: u64 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut partition =
        repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    for prepare in prepares {
        partition.on_replicate(prepare).await;
    }
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, partition);
    let request = Message::<iggy_binary_protocol::RequestPreparesHeader>::new(size_of::<
        iggy_binary_protocol::RequestPreparesHeader,
    >())
    .transmute_header(
        |_, header: &mut iggy_binary_protocol::RequestPreparesHeader| {
            header.command = Command::RequestPrepares;
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = REPAIR_PRIMARY;
            header.from_op = 3;
            header.to_op = HEAD;
            header.size = u32::try_from(std::mem::size_of_val(header)).unwrap();
            header.seal();
        },
    );
    sent.borrow_mut().clear();
    owner.on_request_prepares(&request).await;
    assert!(
        !sent.borrow().is_empty(),
        "the unblocked replica serves this range"
    );
    sent.borrow_mut().clear();
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .unwrap()
        .defer_view_truncation(3..=u64::MAX, Vec::new(), None);
    owner.on_request_prepares(&request).await;
    assert!(
        sent.borrow().is_empty(),
        "unproven entries must not reach a peer"
    );
}
