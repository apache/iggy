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
use crate::deployment::SlotSettings;
use crate::migrate::{MigrationEffect as Effect, MigrationOutcome as Outcome};
use crate::selection::STORAGE_IDENTITY_FILE;
use iggy::prelude::{
    ClusterMigrationDecision, ClusterNodeId, MigrationAttestation, MigrationDigest,
    StorageIncarnation,
};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;
use iggy_common::calculate_checksum;
use std::os::unix::fs::PermissionsExt;
use tempfile::tempdir;
use tokio::task::yield_now;

mod decision;
mod grant;
mod keys;

#[tokio::test]
async fn given_an_unusable_opening_key_when_fenced_should_still_allow_a_certified_abort() {
    for replacement in [None, Some(vec![1; 31]), Some(vec![2; 32])] {
        let directory = tempdir().unwrap();
        let mut journal = accepted(directory.path());
        let id = journal.state().open_plan().unwrap().plan.id;
        let path = directory.path().join(format!("{id}.key"));
        let mut world = Fake {
            fail: Some(Effect::Fence),
            ..Fake::default()
        };
        assert!(matches!(
            drive(&mut journal, &mut world, false).await,
            Err(MigrationError::Pending)
        ));
        if let Some(bytes) = replacement {
            fs::write(&path, bytes).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
        assert!(matches!(
            drive(&mut journal, &mut world, false).await,
            Err(MigrationError::InputChanged(_) | MigrationError::Changed(_))
        ));
        assert_eq!(world.grants, Vec::<RequestKey>::new());
        drop(journal);
        let (mut reopened, _) = Journal::open(directory.path()).unwrap();
        let plan = reopened.state().open_plan().unwrap();
        assert!(matches!(plan.outcomes().last(), Some(Outcome::Fenced(_))));
        assert!(plan.outstanding_migration().is_none());
        drive(&mut reopened, &mut world, true).await.unwrap();
        assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
        assert!(world.decision.is_some_and(|decision| !decision.grant));
        assert!(world.proof.is_some());
    }
}

#[tokio::test]
async fn given_a_lost_grant_reply_when_resuming_should_reuse_the_request_and_open_once() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Grant),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let outstanding = journal
        .state()
        .open_plan()
        .expect("plan")
        .outstanding_migration()
        .expect("grant")
        .request;
    drop(journal);
    let (mut reopened, _) = Journal::open(directory.path()).expect("reopen");
    assert!(matches!(
        drive(&mut reopened, &mut world, true).await,
        Err(MigrationError::GrantRequested)
    ));
    let id = reopened.state().open_plan().unwrap().plan.id;
    let path = directory.path().join(format!("{id}.key"));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    world.fail = Some(Effect::Attest);
    assert!(matches!(
        drive(&mut reopened, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    assert_eq!(world.grants, vec![outstanding, outstanding]);
    fs::rename(saved, &path).unwrap();
    drive(&mut reopened, &mut world, false)
        .await
        .expect("finish");
    assert_eq!(world.grants, vec![outstanding, outstanding]);
    assert_eq!(world.opens, 1);
    let state = Journal::inspect(directory.path()).expect("archived proof");
    let plan = state.latest_plan().expect("plan");
    assert!(plan.verified().is_some());
    let proof = world.proof.expect("proof");
    let decision = world.decision.expect("decision");
    plan.verify_signature(NodeSlot(0), &[1; 32], decision, proof.challenge, &proof)
        .expect("signature");
    for (slot, key, challenge) in [(0, 2, 7), (1, 1, 7), (0, 1, 8)] {
        assert!(
            plan.verify_signature(
                NodeSlot(slot),
                &[key; 32],
                decision,
                [challenge; 32].into(),
                &proof
            )
            .is_err()
        );
    }
}

#[tokio::test]
async fn given_an_unfinished_copy_when_aborting_should_reconcile_source_only() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Copy),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.expect("abort");
    assert_eq!(world.grants, Vec::<RequestKey>::new());
    assert_eq!(world.opens, 0);
    let state = Journal::inspect(directory.path()).expect("replay abort");
    let plan = state.latest_plan().expect("plan");
    assert!(
        plan.outcomes()
            .any(|outcome| matches!(outcome, Outcome::Source))
    );
    assert!(plan.terminal.is_some());
}

#[tokio::test]
async fn given_an_archived_certificate_when_the_source_disappears_should_finish_without_another_grant()
 {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::SelectTarget),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drop(journal);
    let (mut reopened, _) = Journal::open(directory.path()).expect("resume");
    let mut source = deployment(directory.path(), "source");
    let mut target = deployment(directory.path(), "target");
    for deployment in [&mut source, &mut target] {
        deployment.cluster.replica_auth = true;
        deployment.slots = (0..3)
            .map(|id| {
                let mut slot = voter(id, directory.path());
                slot.data_directory = deployment.journal.with_extension(id.to_string());
                slot
            })
            .collect();
    }
    let previous = reopened.state().open_plan();
    assert!(validate_paths(&source, &target, false, previous).is_err());
    for slot in &target.slots {
        fs::create_dir(&slot.data_directory).unwrap();
    }
    validate_paths(&source, &target, false, previous).expect("only destination files are needed");
    assert!(validate_paths(&source, &target, false, None).is_err());
    drive(&mut reopened, &mut world, false)
        .await
        .expect("select and open");
    assert_eq!(world.grants.len(), 1);
    assert_eq!(world.opens, 1);
}

#[tokio::test]
async fn given_a_granted_source_when_its_guard_is_lost_or_swapped_should_block_restore() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).expect("lock"),
        plan.plan.source.uid,
    )
    .expect("source");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&target).expect("lock"),
        plan.plan.target.uid,
    )
    .expect("target");
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .expect("grant");
    let path = source.journal.join(POINTER);
    fs::remove_file(&path).expect("lose source pointer");
    assert!(ensure_available(&source).is_err());
    assert!(ensure_available(&target).is_err());
    let _bytes = fs::copy(target.journal.join(POINTER), &path).expect("swap pointer");
    assert!(ensure_available(&source).is_err());
    assert!(ensure_available(&target).is_err());
}

#[tokio::test]
async fn given_a_granted_source_when_its_journal_is_replaced_by_a_pre_reservation_copy_should_block_restore_and_start()
 {
    let directory = tempdir().expect("directory");
    let mut source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    source.slots = (0..3)
        .map(|id| {
            let mut slot = voter(id, directory.path());
            slot.data_directory = directory.path().join(format!("source-{id}"));
            fs::create_dir(&slot.data_directory).expect("data directory");
            write_identity(&slot.data_directory, id, 11 + u128::from(id));
            slot
        })
        .collect();
    drop(lock(&source).expect("deployment journal"));
    let copy = directory.path().join("source-copy");
    copy_directory(&source.journal, &copy);
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).expect("lock"),
            uid,
        )
        .expect("reserve");
    }
    let mut world = Fake {
        fail: Some(Effect::Attest),
        source_directories: source
            .slots
            .iter()
            .map(|slot| slot.data_directory.clone())
            .collect(),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    assert!(journal.state().open_plan().expect("plan").granted());
    ensure_voter_start(&source, NodeSlot(0)).expect("an original voter during the transfer");
    drive(&mut journal, &mut world, false)
        .await
        .expect("complete");
    let id = journal.state().latest_plan().expect("plan").plan.id;
    drop(journal);
    fs::remove_dir_all(&source.journal).expect("damaged journal");
    fs::rename(&copy, &source.journal).expect("older copy");
    let marker = grant_marker(&source.slots[0].data_directory);
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::GrantRecorded { id: granted, marker: ref path })
            if granted == id && *path == marker
    ));
    assert!(matches!(
        ensure_voter_start(&source, NodeSlot(0)),
        Err(MigrationError::GrantRecorded { id: granted, .. }) if granted == id
    ));
    fs::write(grant_marker(&source.slots[0].data_directory), b"torn").expect("damaged marker");
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::Io { .. })
    ));
}

#[tokio::test]
async fn given_a_reserved_pair_when_restoring_should_block_both_until_the_target_is_verified() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).expect("lock"),
            uid,
        )
        .expect("reserve");
        assert!(matches!(
            ensure_available(deployment),
            Err(MigrationError::GuardHeld { .. })
        ));
    }
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .expect("complete");
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::SourceGranted(_))
    ));
    ensure_available(&target).expect("only the target may restart");
    fs::remove_file(target.journal.join(POINTER)).expect("lose destination guard");
    assert!(matches!(
        ensure_available(&target),
        Err(MigrationError::Reserved)
    ));
}

#[tokio::test]
async fn given_a_grant_when_an_old_cancelled_guard_returns_should_still_block_the_source() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    let mut transfer = plan.plan.clone();
    let mut deployment = lock(&source).expect("lock");
    reserve(
        journal.directory(),
        plan,
        &mut deployment,
        plan.plan.source.uid,
    )
    .expect("first");
    let path = source.journal.join(POINTER);
    let stale = fs::read(&path).expect("old guard");
    drive(&mut journal, &mut Fake::default(), true)
        .await
        .expect("cancel");
    transfer.id = MigrationId::generate().expect("id");
    transfer.verification_key = create_signing_key(journal.directory(), transfer.id).unwrap();
    let _next = journal
        .accept_plan(Digest::of(b"second"), transfer)
        .expect("accept");
    let second = journal.state().open_plan().expect("second");
    reserve(
        journal.directory(),
        second,
        &mut deployment,
        second.plan.source.uid,
    )
    .expect("second");
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .expect("grant");
    fs::write(&path, stale).expect("old pointer");
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::Reserved)
    ));
}

#[tokio::test]
async fn given_an_archived_decision_when_both_signatures_name_one_disk_should_refuse_the_certificate()
 {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Attest),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let plan = journal.state().open_plan().expect("plan");
    let intent = plan.outstanding_migration().expect("attest");
    let Outcome::Certified(proof) = world.perform(plan, intent).await.expect("sign") else {
        panic!("certificate")
    };
    let forged = JournalEntry::MigrationFinished {
        generation: plan.generation,
        step: intent.step,
        outcome: Outcome::Certified(Box::new([proof[0], proof[0]])),
    };
    assert!(journal.append(forged).is_err());
}

#[tokio::test]
async fn given_a_denied_capture_when_aborting_should_release_both_guards_without_a_new_capture() {
    assert!(matches!(
        MigrationError::from_capture(IggyError::ClusterMigrated),
        MigrationError::CaptureRejected(_)
    ));
    for refusal in [
        IggyError::InvalidCommand,
        IggyError::ClusterHistoryFull,
        IggyError::ClusterRevisionChanged,
    ] {
        let code = refusal.as_code();
        assert!(matches!(
            refuse_capture_and_release_guards(refusal).await,
            MigrationError::CaptureRejected(error) if error.as_code() == code
        ));
    }
}

#[tokio::test]
async fn given_a_source_that_granted_an_earlier_migration_when_capturing_should_say_it_stays_sealed()
 {
    let error = refuse_capture_and_release_guards(IggyError::ClusterMigrated).await;
    assert!(matches!(error, MigrationError::SourceMigrated));
    let text = error.to_string();
    assert!(text.contains("never be restored"));
    assert!(!text.contains("start a new migration"));
}

/// Refuse the first capture with `refusal`, check that the plan closed and
/// released both reservations, and return the error the drive reported.
async fn refuse_capture_and_release_guards(refusal: IggyError) -> MigrationError {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).expect("lock"),
        plan.plan.source.uid,
    )
    .expect("source");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&target).expect("lock"),
        plan.plan.target.uid,
    )
    .expect("target");
    let mut world = Fake {
        capture_failure: Some(refusal),
        ..Fake::default()
    };
    let error = drive(&mut journal, &mut world, false)
        .await
        .expect_err("refused capture");
    drop(journal);
    let (reopened, _) = Journal::open(&source.journal.join(DIRECTORY)).unwrap();
    assert!(reopened.state().open_plan().is_none());
    assert!(reopened.state().latest_plan().unwrap().not_started());
    assert!(
        summary(&source)
            .unwrap()
            .unwrap()
            .contains("Both reservations are released")
    );
    assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
    assert_eq!(world.captures, 1);
    ensure_available(&source).expect("source");
    ensure_available(&target).expect("target");
    error
}

#[tokio::test(start_paused = true)]
async fn given_a_refused_capture_when_its_diagnosis_is_cut_short_should_release_both_guards() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).expect("lock"),
            uid,
        )
        .expect("reserve");
    }
    let mut world = Fake {
        capture_failure: Some(IggyError::ClusterMigrationUnsupportedProfile),
        hang_explaining: true,
        ..Fake::default()
    };
    // The diagnosis never returns, as when the operator stops the supervisor
    // while it scans the source topics.
    assert!(
        tokio::time::timeout(
            Duration::from_secs(60),
            drive(&mut journal, &mut world, false)
        )
        .await
        .is_err()
    );
    assert_eq!(world.captures, 1);
    drop(journal);
    let (reopened, _) = Journal::open(&source.journal.join(DIRECTORY)).expect("reopen");
    assert!(reopened.state().open_plan().is_none());
    assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
    ensure_available(&source).expect("source");
    ensure_available(&target).expect("target");
}

#[tokio::test]
async fn given_a_resent_capture_when_refused_by_a_catalog_change_should_keep_the_plan_open() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).expect("lock"),
        plan.plan.source.uid,
    )
    .expect("source");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&target).expect("lock"),
        plan.plan.target.uid,
    )
    .expect("target");
    // Dispatch the capture, then lose the reply, so a resume cannot know whether
    // the first copy reached the source.
    let mut world = Fake {
        fail: Some(Effect::Capture),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    drop(journal);
    let (mut reopened, _) = Journal::open(&source.journal.join(DIRECTORY)).expect("reopen");
    // The re-sent capture is refused by a catalog cause a client can undo without
    // moving the cluster revision, so the refusal is not final for this request.
    let mut resent = Fake {
        capture_failure: Some(IggyError::ClusterMigrationUnsupportedProfile),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut reopened, &mut resent, false).await,
        Err(MigrationError::CaptureHeld(error))
            if error.as_code() == IggyError::ClusterMigrationUnsupportedProfile.as_code()
    ));
    assert_eq!(resent.captures, 1);
    // Keep the plan open and both deployments reserved: releasing now could
    // strand a first copy that still commits.
    assert!(reopened.state().open_plan().is_some());
    assert!(
        summary(&source)
            .unwrap()
            .unwrap()
            .contains("Both reservations stay held until the capture settles")
    );
    assert!(ensure_available(&source).is_err());
    assert!(ensure_available(&target).is_err());
    // Once the source cluster revision moves, the re-sent request can never
    // commit, so an abort settles the capture and releases both reservations.
    resent.capture_failure = Some(IggyError::ClusterRevisionChanged);
    assert!(matches!(
        drive(&mut reopened, &mut resent, true).await,
        Err(MigrationError::CaptureRejected(
            IggyError::ClusterRevisionChanged
        ))
    ));
    assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
    ensure_available(&source).expect("source");
    ensure_available(&target).expect("target");
}

#[tokio::test]
async fn given_a_resent_capture_when_refused_by_an_activation_mismatch_should_release_both_guards()
{
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).expect("lock"),
        plan.plan.source.uid,
    )
    .expect("source");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&target).expect("lock"),
        plan.plan.target.uid,
    )
    .expect("target");
    // Dispatch the capture, then lose the reply, so the resume cannot know
    // whether the first copy reached the source.
    let mut world = Fake {
        fail: Some(Effect::Capture),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    drop(journal);
    let (mut reopened, _) = Journal::open(&source.journal.join(DIRECTORY)).expect("reopen");
    // The re-sent capture meets an unactivated source. The mismatch names the
    // captured revision, and reaching the activation level would move it, so
    // the refusal is final and releases both reservations.
    let mut resent = Fake {
        capture_failure: Some(IggyError::ClusterActivationLevelMismatch),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut reopened, &mut resent, false).await,
        Err(MigrationError::CaptureRejected(error))
            if error.as_code() == IggyError::ClusterActivationLevelMismatch.as_code()
    ));
    assert_eq!(resent.captures, 1);
    assert!(reopened.state().open_plan().is_none());
    assert!(reopened.state().latest_plan().expect("plan").not_started());
    assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
    ensure_available(&source).expect("source");
    ensure_available(&target).expect("target");
}

#[tokio::test]
async fn given_a_recorded_cancel_that_raced_a_grant_when_resuming_should_not_stop_with_grant_requested()
 {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    // The grant commits on the source, but the reply is lost and the supervisor
    // dies before recording the outcome.
    let mut world = Fake {
        lose_reply: Some(Effect::Grant),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    // A cancel is then recorded while the source is unreachable.
    let generation = journal.state().open_plan().expect("plan").generation;
    let _sequence = journal
        .append(JournalEntry::CancelRequested { generation })
        .expect("cancel");
    // The first resume reads the committed grant. It must continue the plan
    // instead of stopping with GrantRequested.
    let mut resume = Fake {
        source_only: true,
        committed: Some(true),
        ..Fake::default()
    };
    let result = resume_source(
        directory.path(),
        Digest::of(b"source"),
        &Action::Resume,
        &mut journal,
        &mut resume,
    )
    .await;
    assert!(matches!(result, Ok(None)), "unexpected resume outcome");
    let plan = journal.state().open_plan().expect("plan stays open");
    assert!(plan.granted());
    assert!(!plan.cancel_requested);
}

#[tokio::test]
async fn given_a_delivered_revocation_with_a_leftover_key_when_resuming_should_remove_it() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let journal_dir = source.journal.join(DIRECTORY);
    let mut journal = accepted(&journal_dir);
    let mut world = Fake {
        fail: Some(Effect::Close),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.expect("abort");
    let plan = journal.state().latest_plan().expect("plan").clone();
    assert_eq!(plan.terminal, Some(Terminal::Cancelled));
    // Simulate a crash right after the revocation turned delivered but before
    // the signing key was removed.
    let record = read_revocation(&journal_dir, &plan)
        .expect("read")
        .expect("record");
    save_revocation(
        &journal_dir,
        &plan,
        &Revocation {
            state: RevocationState::Delivered,
            ..record
        },
    )
    .expect("deliver");
    let key = journal_dir.join(format!("{}.key", plan.plan.id));
    assert!(key.exists());
    let mut resume = Fake::default();
    let _outcome = resume_source(
        directory.path(),
        Digest::of(b"source"),
        &Action::Resume,
        &mut journal,
        &mut resume,
    )
    .await
    .expect("resume");
    assert!(
        !key.exists(),
        "resume should remove the leftover signing key"
    );
}

#[tokio::test]
async fn given_an_unreachable_destination_when_closing_should_abort_without_a_revocation() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        unreachable_destination: true,
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Unreachable { .. })
    ));
    let plan = journal.state().open_plan().expect("plan");
    assert_eq!(
        plan.outstanding_migration().map(|intent| intent.effect),
        Some(Effect::Close)
    );
    assert!(plan.dispatched_close_request().is_none());
    drive(&mut journal, &mut world, true).await.expect("abort");
    let cancelled = journal.state().latest_plan().expect("plan");
    assert_eq!(cancelled.terminal, Some(Terminal::Cancelled));
    assert!(
        read_revocation(journal.directory(), cancelled)
            .expect("read")
            .is_none()
    );
    assert!(!pending(&source).expect("pending"));
}

#[tokio::test]
async fn given_a_pending_revocation_when_checking_either_deployment_should_name_it_and_resume() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().expect("plan");
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).expect("lock"),
            uid,
        )
        .expect("reserve");
    }
    // The Close is dispatched but its reply is lost, so the abort leaves a
    // revocation pending on the destination.
    let mut world = Fake {
        fail: Some(Effect::Close),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.expect("abort");
    let id = journal.state().latest_plan().expect("plan").plan.id;
    for deployment in [&source, &target] {
        let error = ensure_available(deployment).expect_err("revocation pending");
        assert!(matches!(
            error,
            MigrationError::RevocationPending { id: pending, .. } if pending == id
        ));
        assert!(error.to_string().contains("Run resume"));
    }
}

#[tokio::test]
async fn given_a_crash_during_reservation_when_aborting_should_never_begin_capture() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Reserve),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.expect("abort");
    assert_eq!(world.captures, 0);
    assert_eq!(world.reservations, 2);
}

#[test]
fn given_a_partial_reservation_when_cancelling_should_finish_only_the_existing_guard() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let generation = journal.state().open_plan().expect("plan").generation;
    let _sequence = journal
        .append(JournalEntry::CancelRequested { generation })
        .expect("cancel");
    let plan = journal.state().open_plan().expect("plan");
    let guard = Guard {
        journal: journal.directory().to_owned(),
        generation,
        uid: plan.plan.source.uid,
        id: plan.plan.id,
    };
    let pointer = source.journal.join(POINTER);
    archive(&pointer, &serde_json::to_vec(&guard).expect("guard")).expect("publish");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).expect("source"),
        guard.uid,
    )
    .expect("reconcile");
    reserve(
        journal.directory(),
        plan,
        &mut lock(&target).expect("target"),
        plan.plan.target.uid,
    )
    .expect("untouched");
    check_guard(journal.directory(), plan, &source.journal, guard.uid).expect("durable");
    assert!(!target.journal.join(POINTER).exists());
    let _done = journal
        .append(JournalEntry::CancellationApplied { generation })
        .expect("cancelled");
    ensure_available(&source).expect("released");
    ensure_available(&target).expect("unused");
}

#[test]
fn given_an_imported_destination_when_becoming_a_source_should_advance_the_prior_generation() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let prior = accepted(&directory.path().join("prior"));
    let plan = prior.state().open_plan().expect("transfer");
    reserve(
        prior.directory(),
        plan,
        &mut lock(&source).expect("lock"),
        plan.plan.target.uid,
    )
    .expect("guard");
    let (fresh, _) = Journal::open(&source.journal.join(DIRECTORY)).expect("journal");
    assert_eq!(
        next_generation(&source, fresh.state()).expect("successor"),
        PlanGeneration(2)
    );
}

fn deployment(directory: &Path, name: &str) -> Deployment {
    let journal = directory.join(name);
    fs::create_dir(&journal).expect("journal");
    toml::from_str(&format!(
        r#"journal = "{}"
restart_policies_disabled = true
slots = []
[cluster]
username = "iggy"
password = {{ source = "file", path = "password" }}
activation_level = 2
"#,
        journal.display()
    ))
    .expect("settings")
}

fn accepted(directory: &Path) -> Journal {
    let (mut journal, _) = Journal::open(directory).expect("journal");
    let inventory = |uid| Inventory {
        uid: ClusterLifetime(uid),
        epoch: 3,
        voters: BTreeMap::from([
            (NodeSlot(0), DiskIncarnation(11)),
            (NodeSlot(1), DiskIncarnation(12)),
            (NodeSlot(2), DiskIncarnation(13)),
        ]),
    };
    let id = MigrationId::generate().expect("id");
    let plan = Transfer {
        id,
        verification_key: create_signing_key(directory, id).expect("opening key"),
        source: inventory(42),
        target: inventory(44),
        target_journal: directory.parent().unwrap().parent().unwrap().join("target"),
        previous_target_guard: None,
        keys: BTreeMap::from([
            (NodeSlot(0), Digest::of(&[1; 32])),
            (NodeSlot(1), Digest::of(&[2; 32])),
            (NodeSlot(2), Digest::of(&[3; 32])),
        ]),
        config: directory.join("config"),
        inputs: Digest::of(b"inputs"),
        source_input: Digest::of(b"source"),
        window: 30,
        retire: None,
    };
    let _generation = journal
        .accept_plan(Digest::of(b"plan"), plan)
        .expect("accept");
    journal
}

#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent fault switches for the test double"
)]
struct Fake {
    reservations: usize,
    captures: usize,
    capture_attempts: Vec<(RequestKey, Option<u64>)>,
    revision: u64,
    already_aborting: bool,
    capture_failure: Option<IggyError>,
    export_failure: Option<MigrationError>,
    fail_release: bool,
    fail: Option<Effect>,
    opens: usize,
    grants: Vec<RequestKey>,
    decision: Option<ClusterMigrationDecision>,
    proof: Option<MigrationAttestation>,
    source_clock: Option<Duration>,
    prepare_seals: usize,
    fail_prepare_seal: bool,
    decision_reads: usize,
    unknown_source: usize,
    committed: Option<bool>,
    lose_reply: Option<Effect>,
    hang: Option<Effect>,
    /// Never finish explaining a refused capture.
    hang_explaining: bool,
    source_only: bool,
    source_directories: Vec<PathBuf>,
    unreachable_destination: bool,
    /// A file this double removes when it performs the effect.
    remove_at: Option<(Effect, PathBuf)>,
}

impl Fake {
    fn commit(&mut self, plan: &Plan, grant: bool) -> Result<Outcome> {
        let mut record = ClusterMigrationDecision {
            grant,
            op: 21,
            checksum: 33,
            digest: MigrationDigest::default(),
        };
        record.digest = plan.decision_digest(record)?;
        self.decision = Some(record);
        Ok(if grant {
            Outcome::Granted(record)
        } else {
            Outcome::Aborted(record)
        })
    }
}

impl World for Fake {
    fn source_only(&self) -> bool {
        self.source_only
    }

    fn source_directories(&self) -> Vec<PathBuf> {
        self.source_directories.clone()
    }

    async fn capture_revision(&mut self, _plan: &Plan) -> Result<u64> {
        yield_now().await;
        Ok(self.revision)
    }

    async fn connect_destination(&mut self, _plan: &Plan) -> Result<()> {
        yield_now().await;
        if self.unreachable_destination {
            return Err(MigrationError::Unreachable {
                deployment: PathBuf::from("destination"),
                reason: "connection refused".into(),
            });
        }
        Ok(())
    }

    async fn prepare_seal(&mut self, _plan: &Plan) -> Result<()> {
        yield_now().await;
        self.prepare_seals += 1;
        if self.fail_prepare_seal {
            return Err(MigrationError::CopyLagging {
                remaining: 100,
                limit: 10,
            });
        }
        Ok(())
    }

    async fn source_clock(&mut self, _plan: &Plan) -> Result<Duration> {
        yield_now().await;
        self.source_clock.map_or_else(now, Ok)
    }

    async fn source_decision(&mut self, plan: &Plan) -> Result<Option<Outcome>> {
        yield_now().await;
        self.decision_reads += 1;
        if self.unknown_source > 0 {
            self.unknown_source -= 1;
            return Err(MigrationError::Unreachable {
                deployment: PathBuf::from("source"),
                reason: "no primary".into(),
            });
        }
        self.committed
            .map(|grant| self.commit(plan, grant))
            .transpose()
    }

    fn release_target(&mut self, _plan: &Plan) -> Result<()> {
        if self.fail_release {
            return Err(MigrationError::Pending);
        }
        Ok(())
    }

    async fn explain_capture_refusal(&mut self, _plan: &Plan, _error: &IggyError) {
        yield_now().await;
        if self.hang_explaining {
            std::future::pending::<()>().await;
        }
    }

    async fn perform(&mut self, plan: &Plan, intent: &MigrationIntent) -> Result<Outcome> {
        yield_now().await;
        if intent.effect == Effect::Reserve {
            self.reservations += 1;
        }
        if intent.effect == Effect::Grant {
            self.grants.push(intent.request);
        }
        if self.hang == Some(intent.effect) {
            self.hang = None;
            std::future::pending::<()>().await;
        }
        if self.fail == Some(intent.effect) {
            self.fail = None;
            return Err(MigrationError::Pending);
        }
        if let Some((effect, path)) = &self.remove_at
            && *effect == intent.effect
        {
            fs::remove_file(path).expect("remove the file");
        }
        let digest = Digest::of(b"root");
        Ok(match intent.effect {
            Effect::Reserve => Outcome::Reserved,
            Effect::Capture => {
                self.captures += 1;
                self.capture_attempts
                    .push((intent.request, intent.expected_revision));
                if self.already_aborting {
                    return Ok(Outcome::CaptureAborting(17));
                }
                if let Some(error) = self.capture_failure.take() {
                    return Err(MigrationError::from_capture(error));
                }
                Outcome::Capturing(17)
            }
            Effect::Export => {
                if let Some(error) = self.export_failure.take() {
                    return Err(error);
                }
                Outcome::Manifest(digest)
            }
            Effect::Close => Outcome::Closed(19),
            Effect::Copy => Outcome::Copied,
            Effect::Seal => Outcome::Sealed(digest),
            Effect::Finish => Outcome::Finished {
                manifest: digest,
                root: digest,
            },
            Effect::Prepare => Outcome::Prepared,
            Effect::Fence => Outcome::Fenced(digest),
            Effect::Grant | Effect::Abort => {
                let grant = *self.committed.get_or_insert(intent.effect == Effect::Grant);
                let outcome = self.commit(plan, grant)?;
                if self.lose_reply == Some(intent.effect) {
                    self.lose_reply = None;
                    return Err(MigrationError::Pending);
                }
                outcome
            }
            Effect::Attest => {
                let decision = self.decision.expect("decision");
                let sign = |slot: u8| {
                    let mut proof = MigrationAttestation {
                        operation_id: 17,
                        node_id: ClusterNodeId::try_from(slot).expect("node"),
                        storage_incarnation: StorageIncarnation::from(11 + u128::from(slot)),
                        boot: 32,
                        decision_op: decision.op,
                        decision_checksum: decision.checksum,
                        configuration_epoch: 3,
                        decision_digest: decision.digest,
                        challenge: [7; 32].into(),
                        mac: MigrationDigest::default(),
                    };
                    proof.mac = (*blake3::keyed_hash(
                        &[slot + 1; 32],
                        &MigrationAttestationResponse::from(proof).signed_bytes(),
                    )
                    .as_bytes())
                    .into();
                    proof
                };
                self.proof = Some(sign(0));
                Outcome::Certified(Box::new([sign(0), sign(1)]))
            }
            Effect::SelectSource => Outcome::Source,
            Effect::SelectTarget => Outcome::Target,
            Effect::Open => {
                self.opens += 1;
                Outcome::Opened
            }
            Effect::Verify => Outcome::Verified(Duration::new(123, 750_000_000)),
            Effect::Retire => Outcome::Retired,
        })
    }
}

#[test]
fn given_a_new_transfer_when_replaying_a_retire_intent_should_refuse_it() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let plan = journal.state().open_plan().unwrap();
    let intent = MigrationIntent {
        deadline_us: None,
        generation: plan.generation,
        step: plan.next_migration_step(),
        request: RequestKey(1),
        expected_revision: None,
        effect: Effect::Retire,
    };
    assert!(
        journal
            .append(JournalEntry::MigrationIntended(intent))
            .is_err()
    );
}

#[tokio::test]
async fn given_an_aborted_transfer_after_capture_when_retrying_should_release_both_guards() {
    let directory = tempdir().unwrap();
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().unwrap();
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).unwrap(),
            uid,
        )
        .unwrap();
    }
    let mut world = Fake {
        fail: Some(Effect::Seal),
        ..Default::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    drive(&mut journal, &mut world, true).await.unwrap();
    ensure_available(&source).unwrap();
    ensure_available(&target).unwrap();
    let prior = journal.state().latest_plan().unwrap();
    let mut retry = prior.plan.clone();
    retry.id = MigrationId::generate().unwrap();
    let _next = journal.accept_plan(Digest::of(b"retry"), retry).unwrap();
    let new = journal.state().open_plan().unwrap();
    reserve(
        journal.directory(),
        new,
        &mut lock(&target).unwrap(),
        new.plan.target.uid,
    )
    .unwrap();
    assert!(ensure_available(&target).is_err());
}

#[tokio::test]
async fn given_a_verified_target_when_the_source_journal_disappears_should_remain_available() {
    let directory = tempdir().unwrap();
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().unwrap();
    for (deployment, uid) in [
        (&source, plan.plan.source.uid),
        (&target, plan.plan.target.uid),
    ] {
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).unwrap(),
            uid,
        )
        .unwrap();
    }
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .unwrap();
    let completed = journal.state().latest_plan().unwrap();
    release_target(journal.directory(), completed, &mut lock(&target).unwrap()).unwrap();
    drop(journal);
    fs::remove_dir_all(&source.journal).unwrap();
    ensure_available(&target).unwrap();
    let next = accepted(&target.journal.join(DIRECTORY));
    let second = next.state().open_plan().unwrap();
    reserve(
        next.directory(),
        second,
        &mut lock(&target).unwrap(),
        second.plan.source.uid,
    )
    .unwrap();
    assert!(ensure_available(&target).is_err());
}

fn voter(slot: u8, path: &Path) -> SlotSettings {
    SlotSettings {
        tcp_tls: None,
        http_tls: None,
        slot,
        executable: PathBuf::new(),
        data_directory: PathBuf::new(),
        configuration: None,
        arguments: Vec::new(),
        environment: BTreeMap::from([(
            "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE".into(),
            path.display().to_string(),
        )]),
        working_directory: None,
        log_file: PathBuf::new(),
        tcp: String::new(),
        http: String::new(),
    }
}

fn write_identity(data_directory: &Path, node: u8, incarnation: u128) {
    let mut identity = Vec::new();
    identity.extend_from_slice(&0x5349_444eu32.to_le_bytes());
    identity.extend_from_slice(&1u16.to_le_bytes());
    identity.extend_from_slice(&42u128.to_le_bytes());
    identity.push(node);
    identity.extend_from_slice(&incarnation.to_le_bytes());
    identity.extend_from_slice(&calculate_checksum(&identity).to_le_bytes());
    fs::write(data_directory.join(STORAGE_IDENTITY_FILE), identity).expect("identity");
}

fn copy_directory(from: &Path, to: &Path) {
    fs::create_dir(to).expect("copy");
    for entry in fs::read_dir(from).expect("entries") {
        let entry = entry.expect("entry");
        let destination = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_directory(&entry.path(), &destination);
        } else {
            let _bytes = fs::copy(entry.path(), destination).expect("file");
        }
    }
}

#[tokio::test]
async fn given_one_lost_key_invalid_disk_or_stalled_voter_when_certifying_should_use_the_other_two()
{
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Attest),
        ..Default::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let plan = journal.state().open_plan().unwrap();
    let decision = world.decision.unwrap();
    let challenge = MigrationDigest::from([7; 32]);
    let slots: Vec<_> = (0..3)
        .map(|id| {
            let path = directory.path().join(format!("{id}.key"));
            if id != 0 {
                fs::write(&path, MigrationDigest::from([id + 1; 32]).to_string()).unwrap();
            }
            voter(id, &path)
        })
        .collect();
    for (restored, stalled) in [(false, false), (true, false), (true, true)] {
        if restored {
            fs::write(
                directory.path().join("0.key"),
                MigrationDigest::from([1; 32]).to_string(),
            )
            .unwrap();
        }
        let certification = live::certify_voters(plan, &slots, decision, challenge, async |node| {
            let slot = u8::from(node);
            if stalled && slot == 0 {
                std::future::pending::<()>().await;
            }
            let mut proof = MigrationAttestation {
                operation_id: 17,
                node_id: node,
                storage_incarnation: StorageIncarnation::from(if slot == 0 {
                    101
                } else {
                    11 + u128::from(slot)
                }),
                boot: 32,
                decision_op: decision.op,
                decision_checksum: decision.checksum,
                configuration_epoch: 3,
                decision_digest: decision.digest,
                challenge,
                mac: MigrationDigest::default(),
            };
            proof.mac = (*blake3::keyed_hash(
                &[slot + 1; 32],
                &MigrationAttestationResponse::from(proof).signed_bytes(),
            )
            .as_bytes())
            .into();
            Ok(proof)
        });
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), certification)
            .await
            .expect("two distinct proofs must complete without the stalled voter")
            .unwrap();
        let Outcome::Certified(proof) = result else {
            panic!("missing certificate")
        };
        assert_eq!(proof.map(|reply| u8::from(reply.node_id)), [1, 2]);
    }
}

#[test]
fn given_cryptography_enabled_in_either_configuration_when_checking_should_refuse_the_slot() {
    let directory = tempdir().unwrap();
    let mut slot = voter(1, directory.path());
    slot.data_directory = directory.path().to_owned();
    let path = directory.path().join("config.toml");
    fs::write(&path, "[encryption]\nenabled = true").unwrap();
    slot.configuration = Some(path);
    assert!(matches!(
        check_configuration(&slot, live::Side::Target),
        Err(MigrationError::Encrypted(1))
    ));
    let _prior = slot
        .environment
        .insert("IGGY_ENCRYPTION_ENABLED".to_owned(), "false".to_owned());
    check_configuration(&slot, live::Side::Target).unwrap();
    let runtime = directory.path().join("runtime");
    fs::create_dir(&runtime).unwrap();
    fs::write(
        runtime.join("current_config.toml"),
        "[encryption]\nenabled = true",
    )
    .unwrap();
    assert!(matches!(
        check_configuration(&slot, live::Side::Target),
        Err(MigrationError::Encrypted(1))
    ));
}

#[test]
fn given_disabled_source_checksums_when_checking_capture_should_refuse_the_slot() {
    let directory = tempdir().unwrap();
    let mut slot = voter(1, directory.path());
    slot.data_directory = directory.path().to_owned();
    let runtime = directory.path().join("runtime");
    fs::create_dir(&runtime).unwrap();
    let running = runtime.join("current_config.toml");
    let config = directory.path().join("core/server/config.toml");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    let disabled = "[partition]\nvalidate_checksum = false";
    let enabled = "[partition]\nvalidate_checksum = true";
    fs::write(&running, enabled).unwrap();
    fs::write(&config, disabled).unwrap();
    assert!(check_configuration(&slot, live::Side::Source).is_err());
    check_configuration(&slot, live::Side::Target).unwrap();
    let env = directory.path().join(".env");
    fs::write(&env, "IGGY_PARTITION_VALIDATE_CHECKSUM=true").unwrap();
    check_configuration(&slot, live::Side::Source).unwrap();
    fs::write(&running, disabled).unwrap();
    assert!(check_configuration(&slot, live::Side::Source).is_err());
    fs::write(&running, enabled).unwrap();
    let _old = slot
        .environment
        .insert("IGGY_PARTITION_VALIDATE_CHECKSUM".into(), "false".into());
    assert!(check_configuration(&slot, live::Side::Source).is_err());
}

#[tokio::test]
async fn given_a_reserved_source_when_aborting_without_the_target_files_should_release_the_source()
{
    let directory = tempdir().unwrap();
    let source = deployment(directory.path(), "source");
    let file = directory.path().join("source.toml");
    fs::write(
        &file,
        format!(
            r#"journal="{}"
restart_policies_disabled=true
[cluster]
username="iggy"
activation_level=2
password={{source="environment",variable="TEST_MIGRATION"}}
[[slots]]
slot=0
executable="/iggy-server"
data_directory="{}"
log_file="/server.log"
tcp="127.0.0.1:8090"
http="http://127.0.0.1:3000"
"#,
            source.journal.display(),
            directory.path().join("data").display()
        ),
    )
    .unwrap();
    let target = deployment(directory.path(), "target");
    let template = accepted(&directory.path().join("fixture"));
    let mut transfer = template.state().open_plan().unwrap().plan.clone();
    transfer.source_input = Digest::of(&fs::read(&file).unwrap());
    transfer.target_journal = target.journal.clone();
    let (mut journal, _) = Journal::open(&source.journal.join(DIRECTORY)).unwrap();
    let _generation = journal.accept_plan(Digest::of(b"test"), transfer).unwrap();
    let plan = journal.state().open_plan().unwrap();
    reserve(
        journal.directory(),
        plan,
        &mut lock(&source).unwrap(),
        plan.plan.source.uid,
    )
    .unwrap();
    let pointer = Guard {
        journal: journal.directory().to_owned(),
        generation: plan.generation,
        uid: plan.plan.target.uid,
        id: plan.plan.id,
    };
    archive(
        &target.journal.join(POINTER),
        &serde_json::to_vec(&pointer).unwrap(),
    )
    .unwrap();
    let mut world = Fake {
        fail: Some(Effect::Reserve),
        ..Default::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    assert!(ensure_available(&target).is_err());
    drop(journal);
    assert_eq!(
        execute(&file, Action::Abort).await.unwrap(),
        Terminal::Cancelled
    );
    ensure_available(&source).unwrap();
    ensure_available(&target).unwrap();
    let mut replacement = lock(&target).unwrap();
    let _sequence = replacement
        .append(JournalEntry::MigrationGuard(Digest::of(b"new transfer")))
        .unwrap();
    assert!(ensure_available(&target).is_err());
}

#[tokio::test]
async fn given_a_migration_when_reading_status_should_distinguish_pending_from_completed() {
    let directory = tempdir().unwrap();
    let source = deployment(directory.path(), "source");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    assert!(pending(&source).unwrap());
    assert!(summary(&source).unwrap().unwrap().contains("accepted"));
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .unwrap();
    assert!(!pending(&source).unwrap());
    assert!(summary(&source).unwrap().unwrap().contains("Verify"));
    let json = serde_json::to_string(&status(&source).unwrap().unwrap()).unwrap();
    assert!(json.contains("Verified"));
}

#[test]
fn given_one_duplicate_source_key_when_planning_should_name_its_slot() {
    let directory = tempdir().unwrap();
    let mut source = deployment(directory.path(), "source");
    let file = directory.path().join("voter.key");
    fs::write(&file, MigrationDigest::from([1; 32]).to_string()).unwrap();
    source.slots = vec![voter(0, &file), voter(1, &file)];
    assert!(matches!(
        live::keys(&source),
        Err(MigrationError::Key { slot: 1, .. })
    ));
}

#[tokio::test]
async fn given_a_transient_capture_refusal_when_resuming_should_keep_the_same_transfer() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        capture_failure: Some(IggyError::ClusterNodeStorageUnknown),
        ..Default::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Client(IggyError::ClusterNodeStorageUnknown))
    ));
    let pending = journal
        .state()
        .open_plan()
        .unwrap()
        .outstanding_migration()
        .unwrap()
        .request;
    drive(&mut journal, &mut world, false).await.unwrap();
    let completed = journal.state().latest_plan().unwrap();
    assert_eq!(completed.migration[1].intent.request, pending);
    assert_eq!(completed.terminal, Some(Terminal::Completed));
    assert_eq!(world.captures, 2);
}

#[test]
fn given_user_mappings_when_planning_should_check_file_access_coverage_and_target_conflicts() {
    let directory = tempdir().unwrap();
    let password_file = directory.path().join("mapped");
    fs::write(&password_file, "sufficient\n").unwrap();
    fs::set_permissions(&password_file, fs::Permissions::from_mode(0o644)).unwrap();
    let user = |id, name: &str| User {
        id,
        username: name.to_owned(),
        password_file: password_file.clone(),
    };
    let mut settings = Settings {
        destination: directory.path().join("target.toml"),
        recovery_window_seconds: 10,
        max_copy_lag_messages: None,
        users: BTreeMap::from([("source".into(), user(1, "original-root"))]),
    };
    assert!(matches!(
        settings.mapping(),
        Err(MigrationError::Deployment(DeploymentError::Read { .. }))
    ));
    fs::set_permissions(&password_file, fs::Permissions::from_mode(0o600)).unwrap();
    let mapping = settings.mapping().unwrap();
    live::check_users(live::Side::Source, &mapping, ["source"]).unwrap();
    live::check_users(live::Side::Target, &mapping, ["bootstrap"]).unwrap();
    assert!(live::check_users(live::Side::Target, &mapping, ["original-root"]).is_err());
    assert!(live::check_users(live::Side::Source, &mapping, ["missing"]).is_err());
    assert!(live::check_users(live::Side::Source, &mapping, []).is_err());
    for candidate in [
        user(0, "writer"),
        user(100_000, "writer"),
        user(65_539, "writer"),
        user(1, "writer"),
        user(2, "original-root"),
        user(2, "ab"),
        user(2, &"a".repeat(51)),
    ] {
        let _prior = settings.users.insert("second".into(), candidate);
        assert!(matches!(
            settings.mapping(),
            Err(MigrationError::InvalidProfile(_))
        ));
    }
    let _first = settings
        .users
        .insert("source".into(), user(65_537, "original-root"));
    let _valid = settings
        .users
        .insert("second".into(), user(65_538, "writer"));
    assert!(settings.mapping().is_ok());
    let _second = settings.users.remove("second");
    for invalid in ["", "ab", "multiple\nlines", &"a".repeat(101)] {
        fs::write(&password_file, invalid).unwrap();
        assert!(matches!(
            settings.mapping(),
            Err(MigrationError::Password(_))
        ));
    }
}

#[tokio::test]
async fn given_an_active_transfer_when_starting_should_allow_only_an_original_voter() {
    let directory = tempdir().unwrap();
    let mut source = deployment(directory.path(), "source");
    let mut target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let plan = journal.state().open_plan().unwrap();
    for (deployment, uid) in [
        (&mut source, plan.plan.source.uid),
        (&mut target, plan.plan.target.uid),
    ] {
        let mut slot = voter(0, directory.path());
        slot.data_directory = directory.path().join(uid.0.to_string());
        fs::create_dir(&slot.data_directory).unwrap();
        let path = slot.data_directory.join(STORAGE_IDENTITY_FILE);
        deployment.slots.push(slot);
        reserve(
            journal.directory(),
            plan,
            &mut lock(deployment).unwrap(),
            uid,
        )
        .unwrap();
        assert!(ensure_available(deployment).is_err());
        let disk = |incarnation: u128| {
            let mut identity = Vec::new();
            identity.extend_from_slice(&0x5349_444eu32.to_le_bytes());
            identity.extend_from_slice(&1u16.to_le_bytes());
            identity.extend_from_slice(&uid.0.to_le_bytes());
            identity.push(0);
            identity.extend_from_slice(&incarnation.to_le_bytes());
            identity.extend_from_slice(&calculate_checksum(&identity).to_le_bytes());
            fs::write(&path, identity).unwrap();
        };
        disk(15);
        assert!(ensure_voter_start(deployment, NodeSlot(0)).is_err());
        disk(11);
        ensure_voter_start(deployment, NodeSlot(0)).unwrap();
    }
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .unwrap();
    assert!(matches!(
        ensure_voter_start(&source, NodeSlot(0)),
        Err(MigrationError::SourceGranted(_))
    ));
}

#[tokio::test]
async fn given_a_lost_grant_reply_when_reading_status_should_explain_the_pending_outcome() {
    let directory = tempdir().unwrap();
    let source = deployment(directory.path(), "source");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut world = Fake {
        fail: Some(Effect::Grant),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let text = summary(&source).unwrap().unwrap();
    assert!(text.contains("active. Latest step Grant. Outcome pending. Run resume"));
    drive(&mut journal, &mut world, false).await.unwrap();
    assert!(!summary(&source).unwrap().unwrap().contains("pending"));
}

#[tokio::test]
async fn given_insufficient_attestations_when_certifying_should_name_every_failed_slot() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Attest),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let plan = journal.state().open_plan().unwrap();
    let valid = directory.path().join("voter.key");
    fs::write(&valid, MigrationDigest::from([3; 32]).to_string()).unwrap();
    let slots = [
        voter(0, &directory.path().join("missing")),
        voter(1, &valid),
        voter(2, &valid),
    ];
    let error = live::certify_voters(
        plan,
        &slots,
        world.decision.unwrap(),
        [7; 32].into(),
        async |_| Err("attestation timed out"),
    )
    .await
    .unwrap_err();
    let message = error.to_string();
    for reason in [
        "slot 0 (cannot read key file)",
        "slot 1 (key differs",
        "slot 2 (attestation timed out)",
    ] {
        assert!(message.contains(reason), "{message}");
    }
}

#[test]
fn given_a_new_destination_epoch_when_retiring_should_require_only_the_granted_cluster_identity() {
    let directory = tempdir().unwrap();
    let journal = accepted(directory.path());
    let transfer = journal.state().open_plan().unwrap();
    let mut current = transfer.plan.target.clone();
    current.epoch += 1;
    let _prior = current.voters.insert(NodeSlot(0), DiskIncarnation(200));
    live::check_retirement_uid(transfer, Some(current.uid.0.into())).unwrap();
    assert!(live::check_retirement_uid(transfer, None).is_err());
    assert!(live::check_retirement_uid(transfer, Some(transfer.plan.source.uid.0.into())).is_err());
}

#[test]
fn given_an_accepted_source_before_reservation_when_starting_an_upgrade_should_refuse_it() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let _journal = accepted(&source.journal.join(DIRECTORY));
    assert!(matches!(
        ensure_available(&source),
        Err(MigrationError::Reserved)
    ));
}

#[tokio::test]
async fn given_a_producer_history_block_when_resuming_should_cancel_without_retrying_capture() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        capture_failure: Some(IggyError::ClusterMigrationProducerState),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::CaptureRejected(
            IggyError::ClusterMigrationProducerState
        ))
    ));
    assert_eq!(world.captures, 1);
    assert_eq!(
        journal.state().latest_plan().expect("plan").terminal,
        Some(Terminal::Cancelled)
    );
}

#[tokio::test]
async fn given_a_frozen_catalog_outside_the_profile_when_exporting_should_abort_the_capture() {
    let cases = [
        (
            "retention",
            MigrationError::Retention {
                stream: 1,
                topic: 2,
            },
        ),
        (
            "tiered",
            MigrationError::Tiered {
                stream: 1,
                topic: 2,
            },
        ),
        (
            "unsupported topic",
            MigrationError::UnsupportedTopic {
                stream: 1,
                topic: 2,
            },
        ),
        (
            "unmapped user",
            MigrationError::Transfer(TransferError::UnmappedUser {
                username: "late".to_owned(),
            }),
        ),
        (
            "mapped user deleted before capture",
            MigrationError::MappedUserMissing {
                username: "gone".to_owned(),
            },
        ),
    ];
    for (case, failure) in cases {
        let directory = tempdir().expect("directory");
        let source = deployment(directory.path(), "source");
        let target = deployment(directory.path(), "target");
        let mut journal = accepted(&source.journal.join(DIRECTORY));
        let open = journal.state().open_plan().expect("plan");
        for (deployment, uid) in [
            (&source, open.plan.source.uid),
            (&target, open.plan.target.uid),
        ] {
            reserve(
                journal.directory(),
                open,
                &mut lock(deployment).expect("lock"),
                uid,
            )
            .expect("reserve");
        }
        let mut world = Fake {
            export_failure: Some(failure),
            ..Fake::default()
        };
        drive(&mut journal, &mut world, false).await.expect(case);
        ensure_available(&source).expect(case);
        ensure_available(&target).expect(case);
        let plan = journal.state().latest_plan().expect("plan");
        assert!(
            plan.migration
                .iter()
                .any(|step| step.intent.effect == Effect::Export
                    && step.outcome == Some(Outcome::Withheld)),
            "{case}"
        );
        assert!(
            world.decision.is_some_and(|decision| !decision.grant),
            "{case}"
        );
        assert!(world.grants.is_empty(), "{case}");
        assert_eq!(plan.terminal, Some(Terminal::Cancelled), "{case}");
    }
}

#[tokio::test]
async fn given_a_replaced_guard_when_replaying_a_release_should_preserve_the_new_transfer() {
    let directory = tempdir().expect("directory");
    let source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    let mut journal = accepted(&source.journal.join(DIRECTORY));
    let mut target_lock = lock(&target).expect("target");
    let plan = journal.state().open_plan().expect("plan");
    reserve(
        journal.directory(),
        plan,
        &mut target_lock,
        plan.plan.target.uid,
    )
    .expect("reserve");
    let mut world = Fake {
        fail_release: true,
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let old = journal.state().open_plan().expect("still open");
    release_target(journal.directory(), old, &mut target_lock).expect("released");
    let second = accepted(&target.journal.join(DIRECTORY));
    let next = second.state().open_plan().expect("next");
    reserve(
        second.directory(),
        next,
        &mut target_lock,
        next.plan.source.uid,
    )
    .expect("new guard");
    let guard = target_lock.state().migration_guard;
    target_lock.compact().expect("compact");
    drop(target_lock);
    let mut reopened = lock(&target).expect("after crash");
    release_target(journal.directory(), old, &mut reopened).expect("old receipt");
    assert!(finish_released(&mut journal, Digest::of(b"source")).expect("finish old plan"));
    assert_eq!(terminal(&journal).expect("completed"), Terminal::Completed);
    assert_eq!(reopened.state().migration_guard, guard);
    assert!(ensure_available(&target).is_err());
}

#[test]
fn given_source_configuration_inside_an_archived_disk_when_retiring_should_skip_the_old_path() {
    let directory = tempdir().unwrap();
    let mut source = deployment(directory.path(), "source");
    let target = deployment(directory.path(), "target");
    source.cluster.replica_auth = true;
    source.slots = (0..3)
        .map(|id| {
            let mut slot = voter(id, directory.path());
            slot.data_directory = directory.path().join(format!("data-{id}"));
            slot.configuration = Some(slot.data_directory.join("config.toml"));
            slot
        })
        .collect();
    assert!(validate_paths(&source, &target, false, None).is_err());
    validate_paths(&source, &target, true, None)
        .expect("retirement can resume after the disk moved");
    source.restart_policies_disabled = false;
    assert!(validate_paths(&source, &target, true, None).is_err());
}

#[tokio::test]
async fn given_a_fractional_verification_time_when_retiring_should_wait_for_the_whole_window() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    drive(&mut journal, &mut Fake::default(), false)
        .await
        .unwrap();
    drop(journal);
    let (mut reopened, _) = Journal::open(directory.path()).unwrap();
    let deadline = Duration::new(153, 750_000_000);
    assert!(matches!(
        start_retirement(
            &mut reopened,
            deadline.checked_sub(Duration::from_nanos(1)).unwrap()
        ),
        Err(MigrationError::Window {
            remaining_seconds: 1
        })
    ));
    assert!(start_retirement(&mut reopened, deadline).unwrap());
}

#[test]
fn given_a_whole_second_verification_when_replaying_should_cover_the_truncated_fraction() {
    let outcome = serde_json::from_str::<Outcome>(r#"{"Verified":123}"#).unwrap();
    assert_eq!(outcome, Outcome::Verified(Duration::new(123, 999_999_999)));
}

#[tokio::test]
async fn given_an_unsettled_capture_when_aborting_should_only_reconcile_the_original_request() {
    for refusal in [
        IggyError::Unauthorized,
        IggyError::ClusterOperationActive,
        IggyError::TransientNotCommitted,
    ] {
        let directory = tempdir().unwrap();
        let mut journal = accepted(directory.path());
        let mut world = Fake {
            capture_failure: Some(refusal),
            ..Fake::default()
        };
        assert!(drive(&mut journal, &mut world, false).await.is_err());
        let original = journal
            .state()
            .open_plan()
            .unwrap()
            .outstanding_migration()
            .unwrap()
            .request;
        world.revision = 42;
        world.capture_failure = Some(IggyError::TransientNotCommitted);
        assert!(matches!(
            drive(&mut journal, &mut world, true).await,
            Err(MigrationError::Client(IggyError::TransientNotCommitted))
        ));
        assert!(journal.state().open_plan().unwrap().cancel_requested);
        drop(journal);
        let (mut reopened, _) = Journal::open(directory.path()).unwrap();
        drive(&mut reopened, &mut world, false).await.unwrap();
        assert_eq!(world.capture_attempts, vec![(original, Some(0)); 3]);
        assert!(world.decision.is_some_and(|decision| !decision.grant));
        assert_eq!(
            reopened.state().latest_plan().unwrap().terminal,
            Some(Terminal::Cancelled)
        );
    }
}

#[test]
fn given_source_voter_keys_when_freezing_should_require_explicit_distinct_nonzero_keys() {
    let directory = tempdir().unwrap();
    let mut source = deployment(directory.path(), "source");
    let file = directory.path().join("voter.key");
    source.slots = vec![voter(1, &file)];
    for invalid in [
        "00".repeat(32),
        "+1".repeat(32),
        "ab".repeat(31),
        format!("{}\u{a0}", "ab".repeat(32)),
    ] {
        fs::write(&file, invalid).unwrap();
        assert!(live::keys(&source).is_err());
    }
    fs::write(&file, format!("{}\n", "ab".repeat(32))).unwrap();
    assert_eq!(
        live::keys(&source).unwrap()[&NodeSlot(1)],
        Digest::of(&[0xab; 32])
    );
    source.slots = vec![voter(1, Path::new("voter.key"))];
    source.slots[0].working_directory = Some(directory.path().to_owned());
    assert!(matches!(
        live::keys(&source),
        Err(MigrationError::Key {
            reason: "expected an absolute key path",
            ..
        })
    ));
}

#[test]
fn given_conflicting_environment_files_when_checking_migration_should_compare_the_running_settings()
{
    let directory = tempdir().unwrap();
    let mut slot = voter(1, directory.path());
    slot.data_directory = directory.path().to_owned();
    slot.working_directory = Some(directory.path().to_owned());
    let runtime = directory.path().join("runtime");
    fs::create_dir(&runtime).unwrap();
    fs::write(
        directory.path().join(".env"),
        "IGGY_ENCRYPTION_ENABLED=true\nIGGY_PARTITION_VALIDATE_CHECKSUM=false\n",
    )
    .unwrap();
    fs::write(
        runtime.join("current_config.toml"),
        "[partition]\nvalidate_checksum=true",
    )
    .unwrap();
    slot.environment.extend([
        ("IGGY_ENCRYPTION_ENABLED".into(), "false".into()),
        ("IGGY_PARTITION_VALIDATE_CHECKSUM".into(), "true".into()),
    ]);
    check_configuration(&slot, live::Side::Source).unwrap();
    fs::write(
        runtime.join("current_config.toml"),
        "[partition]\nvalidate_checksum=false",
    )
    .unwrap();
    assert!(matches!(
        check_configuration(&slot, live::Side::Source),
        Err(MigrationError::ChecksumValidation(1))
    ));
}

#[tokio::test]
async fn given_a_crash_before_capture_dispatch_when_aborting_should_replay_the_recorded_revision() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        revision: 75,
        fail: Some(Effect::Capture),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let intent = journal
        .state()
        .open_plan()
        .unwrap()
        .outstanding_migration()
        .unwrap()
        .clone();
    assert_eq!(intent.expected_revision, Some(75));
    assert_eq!(world.captures, 0);
    drop(journal);
    let (mut reopened, _) = Journal::open(directory.path()).unwrap();
    world.revision = 89;
    drive(&mut reopened, &mut world, true).await.unwrap();
    assert_eq!(world.capture_attempts, vec![(intent.request, Some(75))]);
    assert!(world.decision.is_some_and(|record| !record.grant));
    assert!(world.proof.is_some());
    assert_eq!(terminal(&reopened).unwrap(), Terminal::Cancelled);
}

#[tokio::test]
async fn given_a_capture_already_aborting_when_resuming_should_verify_the_decision_and_release() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        already_aborting: true,
        ..Fake::default()
    };
    drive(&mut journal, &mut world, false).await.unwrap();
    let plan = journal.state().latest_plan().unwrap();
    assert_eq!(plan.source_operation().unwrap(), 17);
    assert_eq!(plan.terminal, Some(Terminal::Cancelled));
    assert!(
        plan.outcomes()
            .any(|outcome| matches!(outcome, Outcome::Source))
    );
    assert!(world.proof.is_some());
    assert!(
        world.grants.is_empty(),
        "no authority transfer: {:?}",
        world.grants
    );
    assert_eq!(world.opens, 0);
}

#[tokio::test]
async fn given_a_lost_grant_reply_when_a_source_disk_is_missing_should_only_check_destination_files()
 {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Grant),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    let mut source = deployment(directory.path(), "source");
    let mut target = deployment(directory.path(), "target");
    for deployment in [&mut source, &mut target] {
        deployment.cluster.replica_auth = true;
        deployment.slots = (0..3)
            .map(|id| {
                let mut slot = voter(id, directory.path());
                slot.data_directory = deployment.journal.with_extension(id.to_string());
                let runtime = slot.data_directory.join("runtime");
                fs::create_dir_all(&runtime).unwrap();
                fs::write(
                    runtime.join("current_config.toml"),
                    "[partition]\nvalidate_checksum=true",
                )
                .unwrap();
                slot
            })
            .collect();
    }
    fs::remove_dir_all(&source.slots[2].data_directory).unwrap();
    assert!(validate_paths(&source, &target, false, None).is_err());
    validate_paths(&source, &target, false, journal.state().open_plan()).unwrap();
    let _prior = target.slots[0]
        .environment
        .insert("IGGY_ENCRYPTION_ENABLED".into(), "true".into());
    assert!(matches!(
        validate_paths(&source, &target, false, journal.state().open_plan()),
        Err(MigrationError::Encrypted(0))
    ));
}

#[test]
fn given_relative_migration_files_when_loading_should_refuse_and_name_the_setting() {
    let directory = tempdir().unwrap();
    let config = directory.path().join("migration.toml");
    assert!(
        matches!(Settings::load(&config),Err(MigrationError::Io{path,source}) if path==config && source.kind()==io::ErrorKind::NotFound)
    );
    for (destination, password, setting) in [
        ("other.toml", "/etc/password", "destination"),
        ("/etc/other.toml", "password", "password_file"),
    ] {
        fs::write(&config,format!("destination='{destination}'\nrecovery_window_seconds=5\n[users.reader]\nid=1\nusername='reader'\npassword_file='{password}'")).unwrap();
        assert!(
            matches!(Settings::load(&config), Err(MigrationError::InvalidProfile(reason)) if reason.contains(setting))
        );
    }
}

#[tokio::test]
async fn given_capture_refused_after_a_lost_reply_when_aborting_should_cancel_in_the_same_run() {
    let directory = tempdir().unwrap();
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Capture),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    world.capture_failure = Some(IggyError::ClusterRevisionChanged);
    assert!(matches!(
        drive(&mut journal, &mut world, true).await,
        Err(MigrationError::CaptureRejected(
            IggyError::ClusterRevisionChanged
        ))
    ));
    assert_eq!(terminal(&journal).unwrap(), Terminal::Cancelled);
    assert!(world.decision.is_none());
}
