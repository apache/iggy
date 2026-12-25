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
use crate::supervisor::{KernelBoot, ProcessId, StartTicks};
use std::any::Any;
use std::fs::{File, OpenOptions};
use std::io::Write;
use tempfile::TempDir;

type TestJournal = ControlJournal<String>;

#[test]
fn given_each_record_boundary_when_the_process_dies_there_should_reopen_to_exactly_the_persisted_prefix()
 {
    let directory = TempDir::new().expect("directory");
    let (boundaries, states) = write_one_full_plan(directory.path());
    let bytes = fs::read(records_path(directory.path(), 0)).expect("records");
    assert_eq!(boundaries.last().copied(), Some(bytes.len()));

    for (index, boundary) in boundaries.iter().enumerate() {
        let copy = TempDir::new().expect("copy");
        fs::write(records_path(copy.path(), 0), &bytes[..*boundary]).expect("truncate");

        let reopened = TestJournal::inspect(copy.path()).expect("inspect");

        assert_eq!(reopened, states[index], "boundary {index}");
        let outstanding = reopened.open_plan().and_then(PlanState::outstanding);
        let last_was_intent =
            matches!(last_entry(copy.path()), Some(JournalEntry::StepIntended(_)));
        assert_eq!(outstanding.is_some(), last_was_intent, "boundary {index}");
    }
}

#[test]
fn given_a_torn_last_record_when_reopening_should_discard_it_and_keep_the_persisted_prefix() {
    let directory = TempDir::new().expect("directory");
    let (boundaries, states) = write_one_full_plan(directory.path());
    let bytes = fs::read(records_path(directory.path(), 0)).expect("records");

    for (index, pair) in boundaries.windows(2).enumerate() {
        let [start, end] = [pair[0], pair[1]];
        for cut in start + 1..end {
            let prefix = scan_frames(&bytes[..cut]);
            assert_eq!(prefix.damaged, None, "record {index} cut at {cut}");
            assert_eq!(prefix.valid_bytes, start, "record {index} cut at {cut}");
            if cut != start + 1
                && cut != start + FRAME_HEADER_BYTES
                && cut != end - 1
                && (cut < start + FRAME_HEADER_BYTES || bytes[cut].leading_ones() != 1)
            {
                continue;
            }
            let copy = TempDir::new().expect("copy");
            fs::write(records_path(copy.path(), 0), &bytes[..cut]).expect("tear");

            let (journal, report) = TestJournal::open(copy.path()).expect("open");

            assert_eq!(
                report.discarded_torn_bytes,
                u64::try_from(cut - start).expect("small")
            );
            assert_eq!(
                journal.state().plans,
                states[index].plans,
                "record {index} cut at {cut}"
            );
            assert_eq!(journal.term(), OwnerTerm(states[index].term.0 + 1));
            drop(journal);
            let again = TestJournal::inspect(copy.path()).expect("the tail was truncated");
            assert_eq!(again.plans, states[index].plans);
        }
    }
}

#[test]
fn given_a_corrupt_record_length_when_opening_should_preserve_the_durable_suffix() {
    let directory = TempDir::new().expect("directory");
    let (boundaries, _) = write_one_full_plan(directory.path());
    let path = records_path(directory.path(), 0);
    let mut bytes = fs::read(&path).expect("records");
    let offset = boundaries[2];
    bytes[offset + 2] ^= 0x40;
    fs::write(&path, &bytes).expect("damage");

    let opened = TestJournal::open(directory.path());

    assert!(matches!(opened, Err(JournalError::CorruptRecord { .. })));
    assert_eq!(fs::read(path).expect("records"), bytes);
}

#[test]
fn given_a_missing_checkpoint_when_reopening_should_not_reset_the_generation() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("open");
    journal.compact().expect("compact");
    drop(journal);
    fs::remove_file(directory.path().join(CHECKPOINT_FILE)).expect("lose checkpoint");

    assert!(TestJournal::open(directory.path()).is_err());
    assert!(records_path(directory.path(), 1).exists());
}

#[test]
fn given_a_damaged_record_with_records_after_it_when_opening_should_refuse() {
    let directory = TempDir::new().expect("directory");
    let (boundaries, _) = write_one_full_plan(directory.path());
    let path = records_path(directory.path(), 0);
    let mut bytes = fs::read(&path).expect("records");
    let damaged = boundaries[2] + FRAME_HEADER_BYTES + 3;
    bytes[damaged] ^= 0x40;
    fs::write(&path, &bytes).expect("damage");

    let opened = TestJournal::open(directory.path());

    assert!(
        matches!(opened, Err(JournalError::CorruptRecord { offset, .. }) if offset == u64::try_from(boundaries[2]).expect("small")),
        "{opened:?}"
    );
}

#[test]
fn given_an_open_journal_when_a_second_writer_opens_it_should_be_refused() {
    let directory = TempDir::new().expect("directory");
    let (first, _) = TestJournal::open(directory.path()).expect("first writer");

    let second = TestJournal::open(directory.path());

    assert!(
        matches!(second, Err(JournalError::Locked { .. })),
        "{second:?}"
    );
    drop(first);
    let (third, report) = TestJournal::open(directory.path()).expect("after the first closed");
    assert_eq!(report.term, OwnerTerm(2));
    assert_eq!(third.term(), OwnerTerm(2));
}

#[test]
fn given_a_removed_lock_file_when_resuming_should_still_exclude_a_second_writer() {
    let directory = TempDir::new().expect("directory");
    let (owner, _) = TestJournal::open(directory.path()).expect("writer");
    fs::remove_file(directory.path().join(LOCK_FILE)).expect("remove marker");
    let error = TestJournal::open(directory.path()).expect_err("second writer");
    let JournalError::Locked { process, .. } = &error else {
        panic!("unexpected error: {error}");
    };
    if let Some(pid) = process {
        assert_eq!(*pid, std::process::id());
        assert!(error.to_string().contains(&format!("PID {pid}")));
    }
    drop(owner);
    let (_, report) = TestJournal::open(directory.path()).expect("successor");
    assert_eq!(report.term, OwnerTerm(2));
}

#[test]
fn given_an_inherited_descriptor_when_the_owner_exits_should_release_the_writer_lock() {
    let directory = TempDir::new().expect("directory");
    let (owner, _) = TestJournal::open(directory.path()).expect("writer");
    let inherited = file_store(&owner)
        .lock_file()
        .expect("held lock")
        .try_clone()
        .expect("duplicate lock descriptor");
    drop(owner);

    let (next, _) = TestJournal::open(directory.path()).expect("next writer");
    assert_eq!(next.term(), OwnerTerm(2));
    drop(inherited);
    assert!(matches!(
        TestJournal::open(directory.path()),
        Err(JournalError::Locked { .. })
    ));
}

#[test]
fn given_a_record_from_an_older_or_unclaimed_term_when_appending_should_refuse_it() {
    let directory = TempDir::new().expect("directory");
    drop(TestJournal::open(directory.path()).expect("term 1"));
    let (mut journal, _) = TestJournal::open(directory.path()).expect("term 2");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");

    let stale = journal.append_as(OwnerTerm(1), JournalEntry::CancelRequested { generation });
    let unclaimed = journal.append_as(OwnerTerm(3), JournalEntry::CancelRequested { generation });
    let reclaimed = journal.append_as(OwnerTerm(2), JournalEntry::OwnerClaimed { process: 1 });

    assert!(
        matches!(
            stale,
            Err(JournalError::Conflict(Conflict::StaleTerm {
                found: 1,
                current: 2
            }))
        ),
        "{stale:?}"
    );
    assert!(
        matches!(
            unclaimed,
            Err(JournalError::Conflict(Conflict::UnclaimedTerm {
                found: 3,
                current: 2
            }))
        ),
        "{unclaimed:?}"
    );
    assert!(
        matches!(
            reclaimed,
            Err(JournalError::Conflict(Conflict::StaleTerm { .. }))
        ),
        "{reclaimed:?}"
    );
    assert!(!journal.state().open_plan().expect("open").cancel_requested);
}

#[test]
fn given_a_boot_that_a_stop_ended_when_a_later_stop_names_it_should_refuse_the_replay() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    append_intent(
        &mut journal,
        intent(generation, 1, 11, IntendedEffect::StopProcess, Some(77)),
    );
    finish(&mut journal, generation, 1, stopped());
    let replay = intent(generation, 2, 12, IntendedEffect::StopProcess, Some(77));

    let refused = journal.append(JournalEntry::StepIntended(replay.clone()));
    let _: RecordSequence = journal
        .append(JournalEntry::PlanCompleted { generation })
        .expect("complete");
    journal.compact().expect("compact");
    drop(journal);
    let (mut reopened, _) = TestJournal::open(directory.path()).expect("reopen");
    let next = reopened
        .accept_plan(Digest::of(b"next"), "next".to_owned())
        .expect("next plan");
    let across_plans = reopened.append(JournalEntry::StepIntended(StepIntent {
        generation: next,
        step: StepNumber(1),
        ..replay
    }));

    for refusal in [refused, across_plans] {
        assert!(
            matches!(
                refusal,
                Err(JournalError::Conflict(Conflict::EndedBoot {
                    slot: NodeSlot(1),
                    boot: 77
                }))
            ),
            "{refusal:?}"
        );
    }
}

#[test]
fn given_a_request_identity_used_before_when_intending_another_step_should_refuse() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    append_intent(
        &mut journal,
        intent(generation, 1, 11, IntendedEffect::OpenMaintenance, Some(5)),
    );
    finish(&mut journal, generation, 1, opened());

    let reused = journal.append(JournalEntry::StepIntended(intent(
        generation,
        2,
        11,
        IntendedEffect::CloseMaintenance,
        Some(5),
    )));
    let skipped = journal.append(JournalEntry::StepIntended(intent(
        generation,
        3,
        12,
        IntendedEffect::CloseMaintenance,
        Some(5),
    )));

    assert!(
        matches!(
            reused,
            Err(JournalError::Conflict(Conflict::RequestReused(RequestKey(
                11
            ))))
        ),
        "{reused:?}"
    );
    assert!(
        matches!(
            skipped,
            Err(JournalError::Conflict(Conflict::StepOrder {
                last: 1,
                found: 3
            }))
        ),
        "{skipped:?}"
    );
}

#[test]
fn given_an_uncertain_dispatch_when_reopening_should_keep_it_outstanding_until_an_outcome_answers_it()
 {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    let dispatched = intent(generation, 1, 11, IntendedEffect::StopProcess, Some(77));
    append_intent(&mut journal, dispatched.clone());
    drop(journal);

    let (mut reopened, _) = TestJournal::open(directory.path()).expect("reopen");
    let outstanding = reopened
        .state()
        .open_plan()
        .and_then(PlanState::outstanding)
        .cloned();
    let another = reopened.append(JournalEntry::StepIntended(intent(
        generation,
        2,
        12,
        IntendedEffect::StartProcess {
            executable: Digest::of(b"target"),
        },
        None,
    )));
    let wrong_answer = reopened.append(JournalEntry::StepFinished {
        generation,
        step: StepNumber(1),
        outcome: opened(),
    });
    let completed_early = reopened.append(JournalEntry::PlanCompleted { generation });
    finish(&mut reopened, generation, 1, stopped());

    assert_eq!(outstanding, Some(dispatched));
    assert!(
        matches!(
            another,
            Err(JournalError::Conflict(Conflict::StepOutstanding(1)))
        ),
        "{another:?}"
    );
    assert!(
        matches!(
            wrong_answer,
            Err(JournalError::Conflict(Conflict::OutcomeMismatch { .. }))
        ),
        "{wrong_answer:?}"
    );
    assert!(
        matches!(
            completed_early,
            Err(JournalError::Conflict(Conflict::StepOutstanding(1)))
        ),
        "{completed_early:?}"
    );
    assert!(
        reopened
            .state()
            .open_plan()
            .and_then(PlanState::outstanding)
            .is_none()
    );
    assert!(
        reopened
            .state()
            .ended_boots
            .contains(&(NodeSlot(1), BootIdentity(77)))
    );
}

#[test]
fn given_cancel_and_recovery_records_when_folding_should_keep_the_three_states_apart() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    let status = |current: &TestJournal| current.state().open_plan().map(PlanState::status);

    let recovery = RecoveryRequired {
        slot: Some(NodeSlot(2)),
        cause: RecoveryCause::NodeDidNotReturn,
        choice: RecoveryChoice::RestoreNodeThenResume,
        detail: "node 2 is reachable".to_owned(),
    };
    let _: RecordSequence = journal
        .append(JournalEntry::RecoveryRequired {
            generation,
            recovery,
        })
        .expect("halt");
    let halted = status(&journal);
    let blocked = journal.append(JournalEntry::StepIntended(intent(
        generation,
        1,
        11,
        IntendedEffect::CloseMaintenance,
        Some(5),
    )));
    let cancel_while_halted = journal.append(JournalEntry::CancellationApplied { generation });
    let _: RecordSequence = journal
        .append(JournalEntry::RecoveryCleared { generation })
        .expect("resume");
    let _: RecordSequence = journal
        .append(JournalEntry::CancelRequested { generation })
        .expect("cancel");
    let requested = status(&journal);
    let disruption = journal.append(JournalEntry::StepIntended(intent(
        generation,
        1,
        12,
        IntendedEffect::OpenMaintenance,
        Some(5),
    )));
    let completed = journal.append(JournalEntry::PlanCompleted { generation });
    append_intent(
        &mut journal,
        intent(generation, 1, 13, IntendedEffect::CloseMaintenance, Some(5)),
    );
    finish(
        &mut journal,
        generation,
        1,
        StepOutcome::MaintenanceClosed {
            revision: MembershipRevision(4),
        },
    );
    let _: RecordSequence = journal
        .append(JournalEntry::CancellationApplied { generation })
        .expect("applied");
    let applied = journal.state().latest_plan().map(PlanState::status);
    let after_end = journal.append(JournalEntry::PlanCompleted { generation });

    assert_eq!(halted, Some(PlanStatus::RecoveryRequired));
    assert!(
        matches!(
            blocked,
            Err(JournalError::Conflict(Conflict::RecoveryPending(_)))
        ),
        "{blocked:?}"
    );
    assert!(
        matches!(
            cancel_while_halted,
            Err(JournalError::Conflict(Conflict::CancelNotRequested(_)))
        ),
        "{cancel_while_halted:?}"
    );
    assert_eq!(requested, Some(PlanStatus::CancelRequested));
    assert!(
        matches!(
            disruption,
            Err(JournalError::Conflict(Conflict::DispatchAfterCancel))
        ),
        "{disruption:?}"
    );
    assert!(
        matches!(
            completed,
            Err(JournalError::Conflict(Conflict::DispatchAfterCancel))
        ),
        "{completed:?}"
    );
    assert_eq!(applied, Some(PlanStatus::Cancelled));
    assert!(
        matches!(
            after_end,
            Err(JournalError::Conflict(Conflict::PlanEnded(_)))
        ),
        "{after_end:?}"
    );
}

#[test]
fn given_a_record_that_contradicts_terminal_history_on_disk_when_opening_should_refuse() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    let _: RecordSequence = journal
        .append(JournalEntry::PlanCompleted { generation })
        .expect("complete");
    let forged = JournalRecord {
        format: JOURNAL_FORMAT,
        sequence: journal.state().next_sequence,
        term: journal.term(),
        entry: JournalEntry::<String>::CancellationApplied { generation },
    };
    drop(journal);
    let frame = encode_frame(&serde_json::to_vec(&forged).expect("encode")).expect("frame");
    let path = records_path(directory.path(), 0);
    let mut file = OpenOptions::new()
        .append(true)
        .open(&path)
        .expect("records");
    file.write_all(&frame).expect("append");
    drop(file);

    let opened = TestJournal::open(directory.path());

    assert!(
        matches!(opened, Err(JournalError::Conflict(Conflict::PlanEnded(1)))),
        "{opened:?}"
    );
}

#[test]
fn given_ended_plans_when_compacting_should_prune_them_and_never_accept_their_generations_again() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    for name in ["first", "second"] {
        let generation = journal
            .accept_plan(Digest::of(name.as_bytes()), name.to_owned())
            .expect("plan");
        append_intent(
            &mut journal,
            intent(
                generation,
                1,
                u128::from(generation.0) + 40,
                IntendedEffect::StopProcess,
                Some(u128::from(generation.0)),
            ),
        );
        finish(&mut journal, generation, 1, stopped());
        let _: RecordSequence = journal
            .append(JournalEntry::PlanCompleted { generation })
            .expect("complete");
    }
    journal.compact().expect("compact");
    drop(journal);

    let (mut reopened, _) = TestJournal::open(directory.path()).expect("reopen");
    let pruned = reopened.append(JournalEntry::PlanAccepted {
        generation: PlanGeneration(2),
        digest: Digest::of(b"again"),
        plan: "again".to_owned(),
    });
    let next = reopened
        .accept_plan(Digest::of(b"third"), "third".to_owned())
        .expect("third plan");

    assert!(
        matches!(
            pruned,
            Err(JournalError::Conflict(Conflict::GenerationPruned(2)))
        ),
        "{pruned:?}"
    );
    assert_eq!(next, PlanGeneration(3));
    assert_eq!(reopened.state().plans.len(), 1);
    assert_eq!(reopened.state().ended_boots.len(), 2);
    assert!(!records_path(directory.path(), 0).exists());
}

#[test]
fn given_a_compaction_interrupted_at_each_step_when_reopening_should_recover_one_consistent_state()
{
    let original = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(original.path()).expect("journal");
    let ended = journal
        .accept_plan(Digest::of(b"ended"), "ended".to_owned())
        .expect("ended plan");
    let _: RecordSequence = journal
        .append(JournalEntry::PlanCompleted { generation: ended })
        .expect("complete");
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "plan".to_owned())
        .expect("plan");
    append_intent(
        &mut journal,
        intent(generation, 1, 11, IntendedEffect::StopProcess, Some(9)),
    );
    let before = journal.state().clone();
    assert_eq!(before.plans.len(), 2);
    drop(journal);
    let compacted = TempDir::new().expect("compacted");
    copy_directory(original.path(), compacted.path());
    let (mut compacting, _) = TestJournal::open(compacted.path()).expect("journal");
    compacting.compact().expect("compact");
    let after = compacting.state().clone();
    assert_eq!(after.plans.len(), 1);
    drop(compacting);

    let rotation_only = TempDir::new().expect("rotation");
    copy_directory(original.path(), rotation_only.path());
    fs::write(records_path(rotation_only.path(), 1), b"").expect("empty rotation");
    let staged = TempDir::new().expect("staged");
    copy_directory(original.path(), staged.path());
    fs::write(records_path(staged.path(), 1), b"").expect("empty rotation");
    fs::write(staged.path().join(CHECKPOINT_STAGING_FILE), b"partial").expect("staging");
    let renamed = TempDir::new().expect("renamed");
    copy_directory(compacted.path(), renamed.path());
    let _: u64 = fs::copy(
        records_path(original.path(), 0),
        records_path(renamed.path(), 0),
    )
    .expect("old records");

    for (directory, expected) in [
        (rotation_only.path(), &before),
        (staged.path(), &before),
        (renamed.path(), &after),
    ] {
        let (reopened, _) = TestJournal::open(directory).expect("reopen");
        assert_eq!(
            reopened.state().plans,
            expected.plans,
            "{}",
            directory.display()
        );
        assert_eq!(reopened.state().ended_boots, expected.ended_boots);
        assert!(!directory.join(CHECKPOINT_STAGING_FILE).exists());
        let leftover = u64::from(expected == &before);
        assert!(
            !records_path(directory, leftover).exists(),
            "{}",
            directory.display()
        );
    }
}

#[test]
fn given_a_damaged_checkpoint_when_opening_should_refuse() {
    let directory = TempDir::new().expect("directory");
    let (mut journal, _) = TestJournal::open(directory.path()).expect("journal");
    journal.compact().expect("compact");
    drop(journal);
    let path = directory.path().join(CHECKPOINT_FILE);
    let mut bytes = fs::read(&path).expect("checkpoint");
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    fs::write(&path, &bytes).expect("damage");

    let opened = TestJournal::open(directory.path());

    assert!(
        matches!(opened, Err(JournalError::CorruptCheckpoint(_))),
        "{opened:?}"
    );
}

/// Write one plan through every record kind and return, after each record,
/// the records file length and the folded state.
fn write_one_full_plan(directory: &Path) -> (Vec<usize>, Vec<JournalState<String>>) {
    let (mut journal, _) = TestJournal::open(directory).expect("journal");
    let mut boundaries = Vec::new();
    let mut states = Vec::new();
    let mut mark = |written: &TestJournal| {
        let length = fs::metadata(records_path(directory, 0))
            .expect("records")
            .len();
        boundaries.push(usize::try_from(length).expect("small"));
        states.push(written.state().clone());
    };
    mark(&journal);
    let generation = journal
        .accept_plan(Digest::of(b"plan"), "płan海🦀".to_owned())
        .expect("plan");
    mark(&journal);
    let steps = [
        (IntendedEffect::OpenMaintenance, Some(70), opened()),
        (IntendedEffect::StopProcess, Some(70), stopped()),
        (
            IntendedEffect::StartProcess {
                executable: Digest::of(b"target"),
            },
            None,
            StepOutcome::Started {
                process: process(71),
                reconciled: false,
            },
        ),
        (
            IntendedEffect::AwaitRejoin,
            Some(71),
            StepOutcome::Rejoined {
                observer: NodeSlot(2),
                metadata_view: 3,
                applied: MetadataPosition(120),
            },
        ),
        (
            IntendedEffect::CloseMaintenance,
            Some(71),
            StepOutcome::MaintenanceClosed {
                revision: MembershipRevision(6),
            },
        ),
    ];
    for (number, (effect, boot, outcome)) in (1_u64..).zip(steps) {
        append_intent(
            &mut journal,
            intent(generation, number, u128::from(number) + 10, effect, boot),
        );
        mark(&journal);
        finish(&mut journal, generation, number, outcome);
        mark(&journal);
    }
    let recovery = RecoveryRequired {
        slot: None,
        cause: RecoveryCause::ClusterUnreachable,
        choice: RecoveryChoice::RestoreConnectivityThenResume,
        detail: "no primary".to_owned(),
    };
    for entry in [
        JournalEntry::RecoveryRequired {
            generation,
            recovery,
        },
        JournalEntry::RecoveryCleared { generation },
        JournalEntry::PlanCompleted { generation },
    ] {
        let _: RecordSequence = journal.append(entry).expect("append");
        mark(&journal);
    }
    (boundaries, states)
}

fn intent(
    generation: PlanGeneration,
    step: u64,
    request: u128,
    effect: IntendedEffect,
    boot: Option<u128>,
) -> StepIntent {
    StepIntent {
        generation,
        step: StepNumber(step),
        request: RequestKey(request),
        expected: ExpectedPrior {
            revision: Some(MembershipRevision(5)),
            operation: Some(OperationId(3)),
            observer: Some(NodeSlot(2)),
            metadata_view: Some(3),
            applied_floor: Some(MetadataPosition(110)),
        },
        target: StepTarget {
            slot: NodeSlot(1),
            disk: DiskIncarnation(501),
            boot: boot.map(BootIdentity),
        },
        effect,
    }
}

fn append_intent(journal: &mut TestJournal, intent: StepIntent) {
    let _: RecordSequence = journal
        .append(JournalEntry::StepIntended(intent))
        .expect("intent");
}

fn finish(journal: &mut TestJournal, generation: PlanGeneration, step: u64, outcome: StepOutcome) {
    let _: RecordSequence = journal
        .append(JournalEntry::StepFinished {
            generation,
            step: StepNumber(step),
            outcome,
        })
        .expect("outcome");
}

const fn opened() -> StepOutcome {
    StepOutcome::MaintenanceOpened {
        operation: OperationId(3),
        revision: MembershipRevision(5),
    }
}

const fn stopped() -> StepOutcome {
    StepOutcome::Stopped {
        forced: Some(false),
        reconciled: false,
    }
}

fn process(boot: u128) -> ProcessIdentity {
    ProcessIdentity {
        slot: NodeSlot(1),
        pid: ProcessId(4242),
        start: StartTicks(99),
        kernel_boot: KernelBoot(1),
        boot: BootIdentity(boot),
        executable: Digest::of(b"target"),
        configuration: Digest::of(b"configuration"),
    }
}

fn last_entry(directory: &Path) -> Option<JournalEntry<String>> {
    let bytes = fs::read(records_path(directory, 0)).expect("records");
    let frames = scan_frames(&bytes);
    frames.payloads.last().map(|payload| {
        serde_json::from_slice::<JournalRecord<String>>(payload)
            .expect("record")
            .entry
    })
}

fn file_store(journal: &TestJournal) -> &FileStore {
    let store: &dyn Any = &*journal.store;
    store.downcast_ref::<FileStore>().expect("file store")
}

fn copy_directory(from: &Path, to: &Path) {
    for entry in fs::read_dir(from).expect("read directory") {
        let entry = entry.expect("entry");
        let _: u64 = fs::copy(entry.path(), to.join(entry.file_name())).expect("copy");
    }
}

#[test]
fn given_newer_nonempty_records_when_reopening_an_older_checkpoint_should_refuse() {
    let directory = TempDir::new().expect("journal");
    let (mut owner, _) = TestJournal::open(directory.path()).expect("writer");
    owner.compact().expect("checkpoint");
    drop(owner);
    fs::write(
        records_path(directory.path(), 2),
        b"uncommitted newer records",
    )
    .expect("records");
    let error = TestJournal::open(directory.path()).expect_err("newer records");
    assert!(
        matches!(&error, JournalError::NewerRecords(path) if *path == records_path(directory.path(), 2))
    );
    assert!(error.to_string().contains("records.2"));
}

#[test]
fn given_an_unknown_journal_record_format_when_reopening_should_refuse() {
    let directory = TempDir::new().expect("journal");
    let record = JournalRecord::<String> {
        format: JOURNAL_FORMAT + 1,
        sequence: RecordSequence(0),
        term: OwnerTerm(1),
        entry: JournalEntry::OwnerClaimed { process: 1 },
    };
    fs::write(
        records_path(directory.path(), 0),
        encode_frame(&serde_json::to_vec(&record).expect("json")).expect("frame"),
    )
    .expect("records");
    assert!(
        matches!(TestJournal::open(directory.path()), Err(JournalError::Format { found, expected: JOURNAL_FORMAT }) if found == record.format)
    );
}

#[test]
fn given_rolling_journal_types_when_decoding_should_reject_coordinated_records() {
    let effect = serde_json::json!({"coordinated":"sample_ledger"});
    assert!(serde_json::from_value::<IntendedEffect>(effect).is_err());
    let outcome = serde_json::json!({"coordinated":{"sampled":{"ledger":null}}});
    assert!(serde_json::from_value::<StepOutcome>(outcome).is_err());
    let state = JournalState::<String>::empty();
    let mut json = serde_json::to_value(&state).unwrap();
    assert_eq!(json["selection"], serde_json::Value::Null);
    json["selection"] = serde_json::json!({"epoch":1,"plan":1,"disks":"original","build":"00".repeat(32),"slots":{}});
    assert!(serde_json::from_value::<JournalState<String>>(json).is_err());
}

#[test]
fn given_an_initialized_journal_when_the_first_records_disappear_should_refuse_to_reset() {
    let directory = TempDir::new().unwrap();
    let (mut journal, _) = TestJournal::open(directory.path()).unwrap();
    let _generation = journal
        .accept_plan(Digest::of(b"plan"), String::from("deployment"))
        .unwrap();
    drop(journal);
    fs::remove_file(records_path(directory.path(), 0)).unwrap();
    assert!(matches!(
        TestJournal::inspect(directory.path()),
        Err(JournalError::MissingRecords(_))
    ));
    assert!(matches!(
        TestJournal::open(directory.path()),
        Err(JournalError::MissingRecords(_))
    ));
}

#[test]
fn given_a_failed_append_when_writing_again_should_require_reopening_the_journal() {
    let directory = TempDir::new().unwrap();
    let (mut journal, _) = TestJournal::open(directory.path()).unwrap();
    let read_only = File::open(records_path(directory.path(), 0)).unwrap();
    let store: &mut dyn Any = &mut *journal.store;
    store
        .downcast_mut::<FileStore>()
        .expect("file store")
        .replace_records(&records_name(0), read_only);
    let attempt = |writer: &mut TestJournal| {
        writer.accept_plan(Digest::of(b"plan"), String::from("deployment"))
    };
    assert!(matches!(
        attempt(&mut journal),
        Err(JournalError::Io { .. })
    ));
    assert!(matches!(
        attempt(&mut journal),
        Err(JournalError::ReopenRequired)
    ));
    assert!(matches!(
        journal.compact(),
        Err(JournalError::ReopenRequired)
    ));
    drop(journal);
    let (mut reopened, _) = TestJournal::open(directory.path()).unwrap();
    assert_eq!(attempt(&mut reopened).unwrap(), PlanGeneration(1));
}

#[test]
fn given_a_complete_corrupt_frame_when_inspecting_should_only_expose_the_verified_prefix() {
    let directory = TempDir::new().unwrap();
    let (ends, states) = write_one_full_plan(directory.path());
    let path = records_path(directory.path(), 0);
    let mut bytes = fs::read(&path).unwrap();
    let offset = ends[ends.len() - 2];
    bytes[offset + LENGTH_BYTES] ^= 0x80;
    fs::write(&path, &bytes).unwrap();
    let prefix = TestJournal::inspect_prefix(directory.path()).unwrap();
    let detail = prefix.diagnostic().unwrap();
    let trusted = &states[states.len() - 2];
    assert_eq!(prefix.state(), trusted);
    let plan = trusted.latest_plan().unwrap();
    let step = plan.steps.last().unwrap();
    assert_eq!(step.intent.expected.operation, Some(OperationId(3)));
    assert!(detail.contains(&format!("byte {offset}")), "{detail}");
    assert!(
        detail.contains(&format!(
            "generation {}, last trusted effect close_maintenance on {}, operation 3.",
            plan.generation, step.intent.target.slot
        )),
        "{detail}"
    );
    assert!(detail.contains("Later outcomes are unknown."), "{detail}");
    assert!(prefix.state().open_plan().is_some());
    assert!(TestJournal::inspect(directory.path()).is_err());
    assert!(TestJournal::open(directory.path()).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn given_format_one_records_when_reading_status_should_never_claim_or_rewrite_them() {
    let directory = TempDir::new().unwrap();
    let (_, states) = write_one_full_plan(directory.path());
    let path = records_path(directory.path(), 0);
    let bytes = fs::read(&path).unwrap();
    let mut prior = Vec::new();
    for payload in scan_frames(&bytes).payloads {
        let mut record: JournalRecord<String> = serde_json::from_slice(payload).unwrap();
        record.format = 1;
        prior.extend_from_slice(&encode_frame(&serde_json::to_vec(&record).unwrap()).unwrap());
    }
    fs::write(&path, &prior).unwrap();
    let prefix = TestJournal::inspect_prefix(directory.path()).unwrap();
    assert_eq!(
        prefix.state(),
        states.last().expect("final controller state")
    );
    assert!(matches!(
        prefix.damage(),
        Some(JournalError::Format { found: 1, .. })
    ));
    assert!(matches!(
        TestJournal::open(directory.path()),
        Err(JournalError::Format { found: 1, .. })
    ));
    assert_eq!(fs::read(path).unwrap(), prior);
}
