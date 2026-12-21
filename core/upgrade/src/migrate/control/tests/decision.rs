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
use crate::journal::Conflict;
use crate::migrate::live::{Side, check_opened, check_retirement_uid, matching_status};
use crate::migration::records::{PartitionId, PartitionKey, StreamId, TopicId};
use iggy::prelude::{
    ClusterMigrationPhase, ClusterMigrationStatus, ClusterOperationKind, ClusterUid,
};

#[test]
fn given_a_prepared_step_when_dispatching_should_record_it_once_and_survive_reopen() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let intent = prepare(&mut journal, Effect::Reserve, None);
    assert!(
        journal
            .state()
            .open_plan()
            .expect("plan")
            .migration_prepared
    );
    drop(journal);
    let (mut reopened, _) = Journal::open(directory.path()).expect("reopen");
    assert!(
        reopened
            .state()
            .open_plan()
            .expect("plan")
            .migration_prepared
    );
    let dispatch = JournalEntry::MigrationDispatched {
        generation: intent.generation,
        step: intent.step,
    };
    let _dispatched = reopened.append(dispatch.clone()).expect("dispatch");
    assert!(
        !reopened
            .state()
            .open_plan()
            .expect("plan")
            .migration_prepared
    );
    assert!(reopened.append(dispatch.clone()).is_err());
    finish(&mut reopened, &intent, Outcome::Reserved);
    assert!(reopened.append(dispatch).is_err());

    let capture = prepare(&mut reopened, Effect::Capture, None);
    assert!(
        reopened
            .append(JournalEntry::MigrationFinished {
                generation: capture.generation,
                step: capture.step,
                outcome: Outcome::Capturing(17),
            })
            .is_err(),
        "a step proven unsent cannot report a remote effect"
    );
    let _cancelled = reopened
        .append(JournalEntry::CancelRequested {
            generation: capture.generation,
        })
        .expect("cancel");
    assert!(matches!(
        reopened.append(JournalEntry::MigrationDispatched {
            generation: capture.generation,
            step: capture.step,
        }),
        Err(JournalError::Conflict(Conflict::DispatchAfterCancel))
    ));
    finish(&mut reopened, &capture, Outcome::NotStarted);
}

#[tokio::test]
async fn given_a_lost_grant_reply_when_resuming_should_read_the_committed_winner_before_any_resend()
{
    for (case, mut world, grants, completed) in [
        (
            "granted, reply lost",
            Fake {
                lose_reply: Some(Effect::Grant),
                ..Fake::default()
            },
            1,
            true,
        ),
        (
            "source primary aborted first, reply lost",
            Fake {
                lose_reply: Some(Effect::Grant),
                committed: Some(false),
                ..Fake::default()
            },
            1,
            false,
        ),
        (
            "request lost before the source saw it",
            Fake {
                fail: Some(Effect::Grant),
                ..Fake::default()
            },
            2,
            true,
        ),
    ] {
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        assert!(
            matches!(
                drive(&mut journal, &mut world, false).await,
                Err(MigrationError::Pending)
            ),
            "{case}"
        );
        let plan = journal.state().open_plan().expect("plan");
        assert!(!plan.migration_prepared, "{case}");
        let request = plan.outstanding_migration().expect("grant").request;
        assert_eq!(world.decision_reads, 0, "{case}");
        drive(&mut journal, &mut world, false)
            .await
            .expect("resume");
        assert_eq!(world.decision_reads, 1, "{case}");
        assert_eq!(world.grants, vec![request; grants], "{case}");
        let expected = if completed {
            Terminal::Completed
        } else {
            Terminal::Cancelled
        };
        assert_eq!(terminal(&journal).expect("terminal"), expected, "{case}");
        assert_eq!(world.opens, usize::from(completed), "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_unknown_source_when_reading_a_lost_decision_should_back_off_and_never_resend() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        lose_reply: Some(Effect::Grant),
        unknown_source: usize::MAX,
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let started = Instant::now();
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Unreachable { .. })
    ));
    assert_eq!(world.decision_reads, DECISION_ATTEMPTS as usize);
    assert_eq!(started.elapsed(), Duration::from_millis(15_750));
    assert_eq!(world.grants.len(), 1);
    assert!(
        journal
            .state()
            .open_plan()
            .expect("plan")
            .outstanding_migration()
            .is_some()
    );

    world.unknown_source = 3;
    world.decision_reads = 0;
    let resumed_at = Instant::now();
    drive(&mut journal, &mut world, false)
        .await
        .expect("resume");
    assert_eq!(world.decision_reads, 4);
    assert_eq!(resumed_at.elapsed(), Duration::from_millis(1_750));
    assert_eq!(world.grants.len(), 1);
    assert_eq!(terminal(&journal).expect("terminal"), Terminal::Completed);
}

#[tokio::test(start_paused = true)]
async fn given_a_source_election_before_or_after_the_decision_when_resuming_should_commit_one_decision()
 {
    for (case, mut world, resent) in [
        (
            "election before the decision",
            Fake {
                fail: Some(Effect::Grant),
                unknown_source: 2,
                ..Fake::default()
            },
            true,
        ),
        (
            "election after the decision",
            Fake {
                lose_reply: Some(Effect::Grant),
                unknown_source: 2,
                ..Fake::default()
            },
            false,
        ),
    ] {
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        assert!(
            drive(&mut journal, &mut world, false).await.is_err(),
            "{case}"
        );
        drive(&mut journal, &mut world, false)
            .await
            .expect("resume");
        let request = world.grants[0];
        let expected = if resent {
            vec![request, request]
        } else {
            vec![request]
        };
        assert_eq!(world.grants, expected, "{case}");
        assert_eq!(world.decision_reads, 3, "{case}");
        assert!(
            world.decision.is_some_and(|decision| decision.grant),
            "{case}"
        );
        assert_eq!(world.opens, 1, "{case}");
    }
}

#[tokio::test]
async fn given_an_unsent_grant_or_capture_when_cancelled_should_withhold_it_without_a_source_read()
{
    {
        let directory = tempdir().expect("directory");
        let mut journal = fenced(directory.path());
        let _grant = prepare(&mut journal, Effect::Grant, None);
        let mut world = Fake::default();
        drive(&mut journal, &mut world, true).await.expect("abort");
        assert_eq!(world.grants, Vec::new());
        assert_eq!(world.decision_reads, 0);
        assert!(world.decision.is_some_and(|decision| !decision.grant));
        assert_eq!(terminal(&journal).expect("terminal"), Terminal::Cancelled);
    }

    {
        let directory = tempdir().expect("directory");
        let mut journal = fenced(directory.path());
        let _grant = prepare(&mut journal, Effect::Grant, None);
        let mut world = Fake::default();
        drive(&mut journal, &mut world, false).await.expect("grant");
        assert_eq!(world.grants.len(), 1);
        assert_eq!(world.decision_reads, 0, "an unsent grant needs no read");
        assert_eq!(terminal(&journal).expect("terminal"), Terminal::Completed);
    }

    {
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        let reserve = prepare(&mut journal, Effect::Reserve, None);
        dispatch(&mut journal, &reserve);
        finish(&mut journal, &reserve, Outcome::Reserved);
        let _capture = prepare(&mut journal, Effect::Capture, None);
        let mut world = Fake::default();
        drive(&mut journal, &mut world, true).await.expect("abort");
        assert_eq!(world.capture_attempts, Vec::new());
        assert!(world.decision.is_none());
        let plan = journal.state().latest_plan().expect("plan");
        assert!(matches!(plan.outcomes().last(), Some(Outcome::NotStarted)));
        assert_eq!(plan.terminal, Some(Terminal::Cancelled));
    }
}

#[test]
fn given_clock_readings_when_computing_the_seal_deadline_should_refuse_zero_overflow_and_skew() {
    let base = Duration::from_secs(1_000);
    let limit_ms = 15_000;
    for (case, local, source, expected) in [
        (
            "zero host clock",
            Duration::ZERO,
            base,
            Err(DeadlineRefusal::Zero),
        ),
        (
            "zero source clock",
            base,
            Duration::ZERO,
            Err(DeadlineRefusal::Zero),
        ),
        (
            "past the duration range",
            Duration::MAX,
            Duration::MAX,
            Err(DeadlineRefusal::Overflow),
        ),
        (
            "past the microsecond range",
            Duration::from_secs(u64::MAX / 1_000_000),
            Duration::from_secs(u64::MAX / 1_000_000),
            Err(DeadlineRefusal::Overflow),
        ),
        (
            "source ahead",
            base,
            base + Duration::from_secs(16),
            Err(DeadlineRefusal::Skewed {
                skew_ms: 16_000,
                limit_ms,
            }),
        ),
        (
            "source behind",
            base,
            base.checked_sub(Duration::from_secs(16)).expect("sub"),
            Err(DeadlineRefusal::Skewed {
                skew_ms: 16_000,
                limit_ms,
            }),
        ),
        (
            "skew within the limit",
            base,
            base + Duration::from_secs(10),
            Ok(1_060_000_000),
        ),
    ] {
        assert_eq!(seal_deadline(local, source), expected, "{case}");
    }
}

#[test]
fn given_a_recorded_deadline_when_resuming_should_refuse_missing_elapsed_and_rolled_back_clocks() {
    let local = Duration::from_secs(1_000);
    let micros = |time: Duration| u64::try_from(time.as_micros()).expect("micros");
    for (case, deadline, expected) in [
        ("missing", None, Err(DeadlineRefusal::Zero)),
        ("zero", Some(0), Err(DeadlineRefusal::Zero)),
        (
            "elapsed",
            Some(micros(local) - 1),
            Err(DeadlineRefusal::Elapsed),
        ),
        ("now", Some(micros(local)), Err(DeadlineRefusal::Elapsed)),
        (
            "clock rolled back",
            Some(micros(local + PAUSE_BUDGET + Duration::from_secs(1))),
            Err(DeadlineRefusal::RolledBack {
                remaining_ms: 61_000,
            }),
        ),
        (
            "within the budget",
            Some(micros(local + Duration::from_secs(30))),
            Ok(Duration::from_secs(30)),
        ),
    ] {
        assert_eq!(pause_remaining(deadline, local), expected, "{case}");
    }
}

#[tokio::test]
async fn given_an_unusable_seal_deadline_when_resuming_should_abort_without_sending_the_seal() {
    let now = now().expect("clock");
    let micros = |time: Duration| u64::try_from(time.as_micros()).expect("micros");
    for (case, deadline, sent) in [
        ("missing", None, false),
        ("zero", Some(0), false),
        ("elapsed", Some(micros(now) - 1), true),
        (
            "clock rolled back",
            Some(micros(now + PAUSE_BUDGET * 2)),
            true,
        ),
    ] {
        let directory = tempdir().expect("directory");
        let mut journal = copied(directory.path());
        let seal = prepare(&mut journal, Effect::Seal, deadline);
        if sent {
            dispatch(&mut journal, &seal);
        }
        let mut world = Fake::default();
        drive(&mut journal, &mut world, false).await.expect("abort");
        let plan = journal.state().latest_plan().expect("plan");
        assert!(
            plan.migration
                .iter()
                .any(|step| step.intent.effect == Effect::Seal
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
async fn given_a_skewed_source_clock_when_sealing_should_refuse_before_pausing_writes() {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        source_clock: Some(
            now()
                .expect("clock")
                .checked_sub(Duration::from_secs(30))
                .expect("sub"),
        ),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Deadline(DeadlineRefusal::Skewed { .. }))
    ));
    let plan = journal.state().open_plan().expect("plan");
    assert!(plan.outstanding_migration().is_none());
    assert!(plan.seal_intent().is_none());
    assert!(matches!(plan.outcomes().last(), Some(Outcome::Copied)));
    world.source_clock = None;
    drive(&mut journal, &mut world, false)
        .await
        .expect("resume");
    assert_eq!(terminal(&journal).expect("terminal"), Terminal::Completed);
}

#[tokio::test]
async fn given_a_timeout_during_every_call_when_resuming_should_reuse_its_request_and_finish() {
    for effect in [
        Effect::Reserve,
        Effect::Capture,
        Effect::Export,
        Effect::Close,
        Effect::Copy,
        Effect::Seal,
        Effect::Finish,
        Effect::Prepare,
        Effect::Fence,
        Effect::Grant,
        Effect::Attest,
        Effect::SelectTarget,
        Effect::Open,
        Effect::Verify,
    ] {
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        let mut world = Fake {
            fail: Some(effect),
            ..Fake::default()
        };
        assert!(
            matches!(
                drive(&mut journal, &mut world, false).await,
                Err(MigrationError::Pending)
            ),
            "{effect:?}"
        );
        let plan = journal.state().open_plan().expect("plan");
        let intent = plan.outstanding_migration().expect("outstanding").clone();
        assert_eq!(intent.effect, effect);
        assert!(!plan.migration_prepared, "{effect:?}");
        drive(&mut journal, &mut world, false)
            .await
            .expect("resume");
        let finished = journal.state().latest_plan().expect("plan");
        let step = finished
            .migration
            .iter()
            .find(|step| step.intent.effect == effect)
            .expect("step");
        assert_eq!(step.intent.request, intent.request, "{effect:?}");
        assert_eq!(finished.terminal, Some(Terminal::Completed), "{effect:?}");
        assert_eq!(world.opens, 1, "{effect:?}");
    }
    for effect in [Effect::Abort, Effect::Attest, Effect::SelectSource] {
        let directory = tempdir().expect("directory");
        let mut journal = fenced(directory.path());
        let mut world = Fake {
            fail: Some(effect),
            ..Fake::default()
        };
        assert!(
            drive(&mut journal, &mut world, true).await.is_err(),
            "{effect:?}"
        );
        let request = journal
            .state()
            .open_plan()
            .expect("plan")
            .outstanding_migration()
            .expect("outstanding")
            .request;
        drive(&mut journal, &mut world, true).await.expect("abort");
        let plan = journal.state().latest_plan().expect("plan");
        assert!(
            plan.migration
                .iter()
                .any(|step| step.intent.effect == effect && step.intent.request == request),
            "{effect:?}"
        );
        assert_eq!(plan.terminal, Some(Terminal::Cancelled), "{effect:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_call_that_outlives_the_pause_when_driving_should_request_a_source_abort() {
    for effect in [
        Effect::Finish,
        Effect::Prepare,
        Effect::Fence,
        Effect::Grant,
    ] {
        let directory = tempdir().expect("directory");
        let mut journal = accepted(directory.path());
        let mut world = Fake {
            hang: Some(effect),
            // The source primary aborts on its own once the pause deadline passes.
            committed: Some(false),
            ..Fake::default()
        };
        drive(&mut journal, &mut world, false).await.expect("abort");
        let plan = journal.state().latest_plan().expect("plan");
        assert_eq!(plan.terminal, Some(Terminal::Cancelled), "{effect:?}");
        assert_eq!(
            world.grants.len(),
            usize::from(effect == Effect::Grant),
            "{effect:?}"
        );
        assert!(
            world.decision.is_some_and(|decision| !decision.grant),
            "{effect:?}"
        );
        assert_eq!(world.opens, 0, "{effect:?}");
    }
}

#[tokio::test]
async fn given_a_lost_destination_after_the_grant_when_resuming_should_refuse_abort_and_open_once()
{
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Open),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut world, false).await,
        Err(MigrationError::Pending)
    ));
    assert!(matches!(
        drive(&mut journal, &mut world, true).await,
        Err(MigrationError::GrantRequested)
    ));
    assert!(!journal.state().open_plan().expect("plan").cancel_requested);
    drive(&mut journal, &mut world, false)
        .await
        .expect("resume");
    assert_eq!(world.opens, 1);
    assert_eq!(world.grants.len(), 1);
    assert_eq!(terminal(&journal).expect("terminal"), Terminal::Completed);
}

#[tokio::test]
async fn given_another_cluster_or_an_earlier_restore_as_destination_when_checking_should_refuse_it()
{
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut world = Fake {
        fail: Some(Effect::Open),
        ..Fake::default()
    };
    assert!(drive(&mut journal, &mut world, false).await.is_err());
    let plan = journal.state().open_plan().expect("plan");
    let manifest = MigrationDigest::from([4; 32]);
    let opened = ClusterMigrationStatus {
        migration_id: plan.plan.id,
        generation: plan.generation.0,
        peer_cluster: ClusterUid::from(plan.plan.source.uid.0),
        phase: ClusterMigrationPhase::Opened,
        catalog_revision: 0,
        groups_total: 1,
        groups_sealed: 1,
        groups_unsealed: 0,
        receipts_total: 1,
        receipts_present: 1,
        manifest,
        target_root: plan.root().expect("root"),
        evidence: plan.grant_digest().expect("evidence"),
        decision: None,
        blocker: None,
    };
    let import = ClusterOperationKind::MigrationImport;
    check_opened(plan, manifest, &opened).expect("opened by this grant");
    assert_eq!(
        matching_status(plan, Side::Target, 19, 19, import, Some(&opened)).expect("this import"),
        opened
    );
    check_retirement_uid(plan, Some(ClusterUid::from(plan.plan.target.uid.0))).expect("uid");

    assert!(check_retirement_uid(plan, Some(ClusterUid::from(plan.plan.source.uid.0))).is_err());
    assert!(check_retirement_uid(plan, None).is_err());
    for (case, status) in [
        (
            "an import from another source",
            ClusterMigrationStatus {
                peer_cluster: ClusterUid::from(0x99),
                ..opened
            },
        ),
        (
            "an earlier attempt",
            ClusterMigrationStatus {
                generation: plan.generation.0.wrapping_sub(1),
                ..opened
            },
        ),
    ] {
        assert!(
            matching_status(plan, Side::Target, 19, 19, import, Some(&status)).is_err(),
            "{case}"
        );
    }
    assert!(matching_status(plan, Side::Target, 19, 18, import, Some(&opened)).is_err());
    assert!(matching_status(plan, Side::Target, 19, 19, import, None).is_err());
    for (case, status) in [
        (
            "restored before the opening",
            ClusterMigrationStatus {
                phase: ClusterMigrationPhase::Prepared,
                evidence: MigrationDigest::default(),
                ..opened
            },
        ),
        (
            "restored with other data",
            ClusterMigrationStatus {
                target_root: MigrationDigest::from([5; 32]),
                ..opened
            },
        ),
        (
            "opened by other evidence",
            ClusterMigrationStatus {
                evidence: MigrationDigest::from([6; 32]),
                ..opened
            },
        ),
    ] {
        assert!(check_opened(plan, manifest, &status).is_err(), "{case}");
    }
    assert!(check_opened(plan, MigrationDigest::from([7; 32]), &opened).is_err());
}

#[test]
fn given_measured_pause_work_when_it_exceeds_the_budget_should_name_the_limiting_partition() {
    let partition = |stream, topic, partition, suffix_bytes, readback_bytes| PartitionWork {
        key: PartitionKey {
            stream: StreamId(stream),
            topic: TopicId(topic),
            partition: PartitionId(partition),
        },
        suffix_bytes,
        readback_bytes,
    };
    let work = [
        partition(1, 1, 0, 0, 100),
        partition(2, 3, 4, 400, 100),
        partition(1, 1, 1, 10, 100),
    ];
    check_pause_estimate(Duration::from_secs(10), &work, PAUSE_BUDGET).expect("fits");
    check_pause_estimate(Duration::from_secs(20), &[], PAUSE_BUDGET).expect("no work");
    let empty_dest = [partition(1, 1, 0, 400, 0)];
    check_pause_estimate(Duration::from_secs(10), &empty_dest, PAUSE_BUDGET)
        .expect("empty destination divides by sampled suffix bytes");
    let empty_refusal = check_pause_estimate(Duration::from_secs(25), &empty_dest, PAUSE_BUDGET)
        .expect_err("empty destination over budget");
    assert!(
        matches!(
            empty_refusal,
            MigrationError::PauseBudget {
                estimated_ms: 75_000,
                budget_ms: 60_000,
                ..
            }
        ),
        "{empty_refusal:?}"
    );
    let refusal = check_pause_estimate(Duration::from_secs(30), &work, PAUSE_BUDGET)
        .expect_err("over budget");
    assert!(
        matches!(
            refusal,
            MigrationError::PauseBudget {
                stream: 2,
                topic: 3,
                partition: 4,
                suffix_bytes: 400,
                readback_bytes: 100,
                estimated_ms: 64_647,
                budget_ms: 60_000,
            }
        ),
        "{refusal:?}"
    );
    let text = refusal.to_string();
    assert!(text.contains("Partition 2/3/4"), "{text}");
    assert!(text.contains("400 suffix bytes"), "{text}");
}

#[tokio::test]
async fn given_a_clock_refusal_at_copied_when_resuming_should_repeat_catch_up_and_estimation_before_seal()
 {
    let directory = tempdir().expect("directory");
    let mut journal = accepted(directory.path());
    let mut skewed = Fake {
        source_clock: Some(now().expect("now") + CLOCK_SKEW_LIMIT + Duration::from_secs(2)),
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut skewed, false).await,
        Err(MigrationError::Deadline(DeadlineRefusal::Skewed { .. }))
    ));
    assert_eq!(skewed.prepare_seals, 0);
    assert!(
        journal
            .state()
            .open_plan()
            .expect("open plan")
            .seal_intent()
            .is_none()
    );

    let mut lagging = Fake {
        fail_prepare_seal: true,
        ..Fake::default()
    };
    assert!(matches!(
        drive(&mut journal, &mut lagging, false).await,
        Err(MigrationError::CopyLagging { .. })
    ));
    assert_eq!(lagging.prepare_seals, 1);
    assert!(
        journal
            .state()
            .open_plan()
            .expect("open plan")
            .seal_intent()
            .is_none()
    );

    let mut healthy = Fake::default();
    drive(&mut journal, &mut healthy, false)
        .await
        .expect("resumed and completed");
    assert_eq!(healthy.prepare_seals, 1);
    assert_eq!(
        journal.state().latest_plan().expect("plan").terminal,
        Some(Terminal::Completed)
    );
}

fn prepare(journal: &mut Journal, effect: Effect, deadline_us: Option<u64>) -> MigrationIntent {
    let plan = journal.state().open_plan().expect("plan");
    let intent = MigrationIntent {
        deadline_us,
        generation: plan.generation,
        step: plan.next_migration_step(),
        request: RequestKey::generate().expect("request"),
        expected_revision: (effect == Effect::Capture).then_some(0),
        effect,
    };
    let _sequence = journal
        .append(JournalEntry::MigrationPrepared(intent.clone()))
        .expect("prepare");
    intent
}

fn dispatch(journal: &mut Journal, intent: &MigrationIntent) {
    let _sequence = journal
        .append(JournalEntry::MigrationDispatched {
            generation: intent.generation,
            step: intent.step,
        })
        .expect("dispatch");
}

fn finish(journal: &mut Journal, intent: &MigrationIntent, outcome: Outcome) {
    let _sequence = journal
        .append(JournalEntry::MigrationFinished {
            generation: intent.generation,
            step: intent.step,
            outcome,
        })
        .expect("finish");
}

fn copied(directory: &Path) -> Journal {
    let mut journal = accepted(directory);
    let digest = Digest::of(b"root");
    for (effect, outcome) in [
        (Effect::Reserve, Outcome::Reserved),
        (Effect::Capture, Outcome::Capturing(17)),
        (Effect::Export, Outcome::Manifest(digest)),
        (Effect::Close, Outcome::Closed(19)),
        (Effect::Copy, Outcome::Copied),
    ] {
        let intent = prepare(&mut journal, effect, None);
        dispatch(&mut journal, &intent);
        finish(&mut journal, &intent, outcome);
    }
    journal
}

fn fenced(directory: &Path) -> Journal {
    let mut journal = copied(directory);
    let digest = Digest::of(b"root");
    let deadline = now().expect("clock") + PAUSE_BUDGET;
    for (effect, outcome) in [
        (Effect::Seal, Outcome::Sealed(digest)),
        (
            Effect::Finish,
            Outcome::Finished {
                manifest: digest,
                root: digest,
            },
        ),
        (Effect::Prepare, Outcome::Prepared),
        (Effect::Fence, Outcome::Fenced(digest)),
    ] {
        let deadline_us =
            (effect == Effect::Seal).then(|| u64::try_from(deadline.as_micros()).expect("micros"));
        let intent = prepare(&mut journal, effect, deadline_us);
        dispatch(&mut journal, &intent);
        finish(&mut journal, &intent, outcome);
    }
    journal
}
