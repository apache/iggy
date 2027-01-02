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
use crate::selector_volume_tests::modes_for;
use journal::partition_journal::FRONTIER_FILE_NAME;
use std::collections::BTreeMap;

#[test]
fn process_crash_preserves_completed_writes_but_power_loss_requires_file_and_directory_sync() {
    block_on(async {
        let storage = storage_for_partition().await;
        storage
            .create_directories(Path::new(DIRECTORY))
            .await
            .unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        let path = Path::new("/partition/value");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"buffered".to_vec()).await.unwrap();
        storage.crash(Crash::Process);
        assert_eq!(
            storage
                .open(path, OpenMode::Read)
                .await
                .unwrap()
                .read(0, 8)
                .await
                .unwrap(),
            b"buffered"
        );
        storage.crash(Crash::PowerLoss);
        assert!(!storage.exists(path).await.unwrap());
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"synced".to_vec()).await.unwrap();
        file.sync().await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert!(
            !storage.exists(path).await.unwrap(),
            "file sync must not imply directory sync"
        );
        replace(&storage, path, b"durable").await.unwrap();
        storage.crash(Crash::PowerLoss);
        assert_eq!(
            storage
                .open(path, OpenMode::Read)
                .await
                .unwrap()
                .read(0, 7)
                .await
                .unwrap(),
            b"durable"
        );
        assert!(
            file.sync().await.is_err(),
            "an old process cannot complete into the new one"
        );
    });
}

#[test]
fn wal_fault_sweep_preserves_acknowledged_history_at_every_io_boundary() {
    block_on(async {
        let chain = expected_chain();
        let mut cases = 0;
        for mutation in [
            Mutation::Append,
            Mutation::CertifyView,
            Mutation::Checkpoint,
            Mutation::CheckpointBufferedTail,
            Mutation::Truncate,
            Mutation::Reset,
        ] {
            let (storage, mut journal) = baseline().await;
            storage.clear_trace();
            mutate(&storage, &mut journal, mutation).await.unwrap();
            let trace = storage.trace();
            for (cut, operation) in trace.iter().enumerate() {
                for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                    for crash in [Crash::Process, Crash::PowerLoss] {
                        for writeback in [false, true] {
                            let (storage, mut journal) = baseline().await;
                            storage.fail_at(cut, mode.clone());
                            let completed = mutate(&storage, &mut journal, mutation).await.is_ok();
                            drop(journal);
                            if writeback {
                                storage.writeback();
                            }
                            storage.crash(crash);
                            let case = format!(
                                "{mutation:?} cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                            );
                            let recovered = PartitionPrepareJournal::open_with_storage(
                                Path::new(WAL),
                                42,
                                7,
                                storage.clone(),
                            )
                            .await
                            .unwrap_or_else(|error| panic!("{case}: {error}"));
                            assert_recovery(
                                &storage, recovered, mutation, completed, &chain, &case,
                            )
                            .await;
                            cases += 1;
                        }
                    }
                }
            }
        }
        eprintln!("partition WAL fault cases: {cases}");
    });
}

#[test]
fn referenced_wal_fault_sweep_preserves_bodies_through_publication_and_reclamation() {
    block_on(async {
        let mut cases = 0;
        for mutation in [
            Mutation::Append,
            Mutation::CertifyView,
            Mutation::Checkpoint,
            Mutation::Truncate,
            Mutation::Reset,
        ] {
            let (storage, mut journal) = referenced_baseline().await;
            storage.clear_trace();
            mutate_referenced(&storage, &mut journal, mutation)
                .await
                .unwrap();
            let trace = storage.trace();
            for (cut, operation) in trace.iter().enumerate() {
                for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                    for crash in [Crash::Process, Crash::PowerLoss] {
                        for writeback in [false, true] {
                            let (storage, mut journal) = referenced_baseline().await;
                            storage.fail_at(cut, mode.clone());
                            let completed = mutate_referenced(&storage, &mut journal, mutation)
                                .await
                                .is_ok();
                            drop(journal);
                            if writeback {
                                storage.writeback();
                            }
                            storage.crash(crash);
                            let context = format!(
                                "{mutation:?} cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                            );
                            let recovered = PartitionPrepareJournal::open_with_storage(
                                Path::new(WAL),
                                42,
                                7,
                                storage.clone(),
                            )
                            .await
                            .unwrap_or_else(|error| panic!("{context}: {error}"));
                            assert_referenced_recovery(&recovered, mutation, completed, &context)
                                .await;
                            cases += 1;
                        }
                    }
                }
            }
        }
        eprintln!("referenced partition WAL fault cases: {cases}");
    });
}

#[test]
fn transfer_fault_sweep_restores_one_complete_materialization_including_the_wal() {
    block_on(async {
        let (storage, mut journal) = baseline().await;
        storage.clear_trace();
        install(&storage, &mut journal).await.unwrap();
        let trace = storage.trace();
        let mut cases = 0;
        for (cut, operation) in trace.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    let (storage, mut journal) = baseline().await;
                    storage.fail_at(cut, mode.clone());
                    let completed = install(&storage, &mut journal).await.is_ok();
                    drop(journal);
                    storage.crash(crash);
                    install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
                        .await
                        .unwrap_or_else(|error| {
                            panic!("install cut {cut} {operation:?} {mode:?} {crash:?}: {error}")
                        });
                    let recovered = PartitionPrepareJournal::open_with_storage(
                        Path::new(WAL),
                        42,
                        7,
                        storage.clone(),
                    )
                    .await
                    .unwrap();
                    let value = storage
                        .open(Path::new("/partition/state"), OpenMode::Read)
                        .await
                        .unwrap()
                        .read(0, 3)
                        .await
                        .unwrap();
                    match recovered.checkpoint_op() {
                        0 => {
                            assert!(!completed);
                            assert_eq!(value, b"old");
                            assert_eq!(recovered.head(), 3);
                        }
                        7 => {
                            assert_eq!(value, b"new");
                            assert_eq!(recovered.head(), 7);
                        }
                        other => panic!("mixed installed state at {other}"),
                    }
                    let expected: &[u8] = if recovered.checkpoint_op() == 0 {
                        b"old"
                    } else {
                        b"new"
                    };
                    for path in MATERIALIZED_FILES {
                        assert_eq!(
                            storage
                                .open(Path::new(path), OpenMode::Read)
                                .await
                                .unwrap()
                                .read(0, 3)
                                .await
                                .unwrap(),
                            expected
                        );
                    }
                    cases += 1;
                }
            }
        }
        eprintln!("partition transfer fault cases: {cases}");
    });
}

#[test]
fn durable_quorum_covers_buffered_predecessors_and_losing_unsynced_replicas() {
    block_on(async {
        for replicas in [1, 2, 3, 5, 7] {
            let sim = crate::Simulator::new(
                replicas,
                std::iter::empty(),
                PacketSimulatorOptions::default(),
            );
            let quorum = sim.replicas[0].shards[0]
                .plane
                .metadata()
                .consensus
                .as_ref()
                .unwrap()
                .quorum_replication();
            let first = prepare(1, 0);
            let second = prepare(2, first.header().checksum);
            let mut disks = Vec::new();
            for replica in 0..replicas {
                let storage = storage_for_partition().await;
                let mut journal = PartitionPrepareJournal::open_with_storage(
                    Path::new(WAL),
                    42,
                    7,
                    storage.clone(),
                )
                .await
                .unwrap();
                journal
                    .append_buffered(first.clone().into_frozen())
                    .await
                    .unwrap();
                if replica < quorum {
                    journal.append(second.clone().into_frozen()).await.unwrap();
                } else {
                    journal
                        .append_buffered(second.clone().into_frozen())
                        .await
                        .unwrap();
                }
                disks.push(storage);
            }
            let mut survivors = 0;
            for storage in disks {
                storage.crash(Crash::PowerLoss);
                let journal =
                    PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                        .await
                        .unwrap();
                if journal.head() == 2 {
                    assert!(journal.contains(first.header()));
                    assert!(journal.contains(second.header()));
                    survivors += 1;
                } else {
                    assert_eq!(journal.head(), 0);
                }
            }
            assert_eq!(survivors, quorum);
        }
    });
}

#[test]
fn stalled_writer_does_not_release_acks_or_block_another_partition() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        persistence
            .append(first.clone().into_frozen(), true)
            .unwrap();
        storage.pause_writes();
        assert!(persistence.start());
        let mut writer = Box::pin(Rc::clone(&persistence).run());
        assert!(poll!(&mut writer).is_pending());
        assert!(!persistence.is_durable(first.header()));
        let independent = storage_for_partition().await;
        let mut journal =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, independent)
                .await
                .unwrap();
        journal.append(first.clone().into_frozen()).await.unwrap();
        assert!(journal.contains(first.header()));
        persistence.truncate_from(1);
        let replacement = prepare_with_payload(1, 0, b"replacement");
        persistence
            .append(replacement.clone().into_frozen(), true)
            .unwrap();
        storage.resume();
        writer.await;
        assert!(!persistence.is_durable(first.header()));
        assert!(persistence.is_durable(replacement.header()));
        storage.crash(Crash::PowerLoss);
        let journal = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert!(journal.contains(replacement.header()));
    });
}

/// A cut queued before the writer runs keeps an earlier queued cut, because the
/// queued replacement of the earlier cut's op extends only the shorter log.
#[test]
fn given_two_queued_truncations_when_the_writer_runs_should_write_the_replacement() {
    const WRITTEN: u64 = 10;
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let mut chain = Vec::new();
        let mut parent = 0;
        for op in 1..=WRITTEN {
            let prepare = prepare(op, parent);
            parent = prepare.header().checksum;
            persistence
                .append(prepare.clone().into_frozen(), true)
                .unwrap();
            chain.push(prepare);
        }
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(persistence.is_durable_through(WRITTEN));

        let kept = &chain[..chain.len() - 1];
        let replacement = prepare_with_payload(
            WRITTEN,
            kept[kept.len() - 1].header().checksum,
            b"replacement",
        );
        let next = prepare(WRITTEN + 1, replacement.header().checksum);
        persistence.truncate_from(WRITTEN);
        persistence
            .append(replacement.clone().into_frozen(), true)
            .unwrap();
        persistence.append(next.into_frozen(), true).unwrap();
        persistence.truncate_from(WRITTEN + 1);
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        assert!(
            persistence.failure().is_none(),
            "{:?}",
            persistence.failure()
        );
        assert!(persistence.is_durable(replacement.header()));

        storage.crash(Crash::PowerLoss);
        let journal = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(journal.head(), WRITTEN);
        assert!(journal.contains(replacement.header()));
        assert!(
            kept.iter()
                .all(|prepare| journal.contains(prepare.header()))
        );
    });
}

#[test]
fn queue_capacity_and_retirement_withhold_unpersisted_acknowledgments() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let mut parent = 0;
        let mut accepted = 0;
        loop {
            let prepare = prepare_with_payload(accepted + 1, parent, b"queued");
            parent = prepare.header().checksum;
            match persistence.append(prepare.into_frozen(), true) {
                Ok(()) => accepted += 1,
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                    break;
                }
            }
        }
        assert!(accepted > 0);
        assert!(!persistence.is_durable_through(accepted));
        persistence.retire();
        assert!(!persistence.start());
        storage.crash(Crash::PowerLoss);
        let journal = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(journal.head(), 0);
    });
}

#[test]
fn interrupted_rollback_can_itself_restart_at_every_io_boundary() {
    block_on(async {
        let storage = interrupted_install().await;
        storage.clear_trace();
        install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
            .await
            .unwrap();
        let trace = storage.trace();
        let mut cases = 0;
        for (cut, operation) in trace.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    let storage = interrupted_install().await;
                    storage.fail_at(cut, mode.clone());
                    let _ =
                        install_backup::recover_with_storage(Path::new(DIRECTORY), &storage).await;
                    storage.crash(crash);
                    install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
                        .await
                        .unwrap_or_else(|error| {
                            panic!("rollback cut {cut} {operation:?} {mode:?} {crash:?}: {error}")
                        });
                    let journal = PartitionPrepareJournal::open_with_storage(
                        Path::new(WAL),
                        42,
                        7,
                        storage.clone(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(journal.head(), 3);
                    assert_eq!(journal.checkpoint_op(), 0);
                    assert_eq!(
                        storage
                            .open(Path::new("/partition/state"), OpenMode::Read)
                            .await
                            .unwrap()
                            .read(0, 3)
                            .await
                            .unwrap(),
                        b"old"
                    );
                    cases += 1;
                }
            }
        }
        eprintln!("partition rollback fault cases: {cases}");
    });
}

async fn assert_materialized_copy_complete(storage: &SimStorage, label: &str) {
    let mut seen = None;
    for path in MATERIALIZED_FILES {
        assert!(
            storage.exists(Path::new(path)).await.unwrap(),
            "{label}: missing materialized file {path}"
        );
        let bytes = storage
            .open(Path::new(path), OpenMode::Read)
            .await
            .unwrap()
            .read(0, 3)
            .await
            .unwrap();
        assert!(
            bytes == b"old" || bytes == b"new",
            "{label}: unexpected contents {bytes:?} at {path}"
        );
        if let Some(expected) = &seen {
            assert_eq!(&bytes, expected, "{label}: mixed copy at {path}");
        } else {
            seen = Some(bytes);
        }
    }
}

#[test]
fn given_unsynced_install_rename_when_recovery_crashes_before_dir_sync_should_keep_complete_copy() {
    block_on(async {
        // Case 1: rename to `.install-backup` took effect in cache without directory sync.
        let (probe, _) = baseline().await;
        probe.clear_trace();
        install_backup::begin_with_storage(Path::new(DIRECTORY), &BTreeSet::new(), &probe)
            .await
            .unwrap();
        let begin_rename = probe
            .trace()
            .iter()
            .rposition(|op| *op == StorageOperation::Rename)
            .unwrap();
        let make_unsynced_backup = || async move {
            let (storage, _journal) = baseline().await;
            storage.clear_trace();
            storage.fail_at(begin_rename, FaultMode::After);
            let _ = install_backup::begin_with_storage(
                Path::new(DIRECTORY),
                &BTreeSet::new(),
                &storage,
            )
            .await;
            storage.crash(Crash::Process);
            storage
        };
        let trace_storage = make_unsynced_backup().await;
        trace_storage.clear_trace();
        install_backup::recover_with_storage(Path::new(DIRECTORY), &trace_storage)
            .await
            .unwrap();
        for cut in 0..trace_storage.trace().len() {
            let storage = make_unsynced_backup().await;
            storage.clear_trace();
            storage.fail_at(cut, FaultMode::After);
            let _ = install_backup::recover_with_storage(Path::new(DIRECTORY), &storage).await;
            let consumers_dir = Path::new("/partition/offsets/consumers");
            if storage.exists(consumers_dir).await.unwrap() {
                storage.sync_directory(consumers_dir).await.unwrap();
            }
            storage.crash(Crash::PowerLoss);
            install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
                .await
                .unwrap();
            assert_materialized_copy_complete(&storage, &format!("unsynced-backup cut={cut}"))
                .await;
        }

        // Case 2: rename to `.install-retired` took effect in cache without directory sync.
        let (probe, mut probe_journal) = baseline().await;
        probe.clear_trace();
        install(&probe, &mut probe_journal).await.unwrap();
        let finish_rename = probe
            .trace()
            .iter()
            .rposition(|op| *op == StorageOperation::Rename)
            .unwrap();
        let make_unsynced_retired = || async move {
            let (storage, mut journal) = baseline().await;
            storage.clear_trace();
            storage.fail_at(finish_rename, FaultMode::After);
            let _ = install(&storage, &mut journal).await;
            drop(journal);
            storage.crash(Crash::Process);
            storage
        };
        let trace_storage = make_unsynced_retired().await;
        trace_storage.clear_trace();
        install_backup::recover_with_storage(Path::new(DIRECTORY), &trace_storage)
            .await
            .unwrap();
        for cut in 0..trace_storage.trace().len() {
            let storage = make_unsynced_retired().await;
            storage.clear_trace();
            storage.fail_at(cut, FaultMode::After);
            let _ = install_backup::recover_with_storage(Path::new(DIRECTORY), &storage).await;
            let retired_consumers = Path::new("/partition/.install-retired/offsets/consumers");
            if storage.exists(retired_consumers).await.unwrap() {
                storage.sync_directory(retired_consumers).await.unwrap();
            }
            storage.crash(Crash::PowerLoss);
            install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
                .await
                .unwrap();
            assert_materialized_copy_complete(&storage, &format!("unsynced-retired cut={cut}"))
                .await;
        }
    });
}

#[test]
fn failed_durable_completion_never_releases_a_prepare_ack() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        persistence
            .append(first.clone().into_frozen(), true)
            .unwrap();
        storage.clear_trace();
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let trace = storage.trace();
        for cut in 0..trace.len() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                let storage = storage_for_partition().await;
                let (persistence, _) =
                    PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                        .await
                        .unwrap();
                persistence
                    .append(first.clone().into_frozen(), true)
                    .unwrap();
                storage.fail_at(cut, mode.clone());
                assert!(persistence.start());
                Rc::clone(&persistence).run().await;
                assert!(persistence.failure().is_some());
                assert!(!persistence.is_durable(first.header()));
                assert!(!persistence.is_durable_through(1));
            }
        }
    });
}

/// A device that writes half a record and reports success leaves bytes no
/// barrier can vouch for. Recovery may refuse the open or drop the torn
/// record, and must never surface it as a valid prepare.
#[test]
fn given_a_silent_tear_at_any_wal_write_when_recovering_should_surface_no_torn_record() {
    block_on(async {
        let chain = expected_chain();
        let mut cases = 0;
        let mut refused = 0;
        for mutation in [
            Mutation::Append,
            Mutation::CertifyView,
            Mutation::Checkpoint,
            Mutation::CheckpointBufferedTail,
            Mutation::Truncate,
            Mutation::Reset,
        ] {
            let (storage, mut journal) = baseline().await;
            storage.clear_trace();
            mutate(&storage, &mut journal, mutation).await.unwrap();
            let writes: Vec<usize> = storage
                .trace()
                .iter()
                .enumerate()
                .filter(|(_, operation)| **operation == StorageOperation::Write)
                .map(|(cut, _)| cut)
                .collect();
            for cut in writes {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    for writeback in [false, true] {
                        let (storage, mut journal) = baseline().await;
                        storage.fail_at(cut, FaultMode::SilentTornWrite);
                        let completed = mutate(&storage, &mut journal, mutation).await.is_ok();
                        drop(journal);
                        if writeback {
                            storage.writeback();
                        }
                        storage.crash(crash);
                        let case =
                            format!("{mutation:?} cut {cut} {crash:?} writeback={writeback}");
                        match PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage.clone(),
                        )
                        .await
                        {
                            Err(error) => {
                                assert_eq!(
                                    error.kind(),
                                    io::ErrorKind::InvalidData,
                                    "{case}: {error}"
                                );
                                // A silent tear can survive a successful sync and a published frontier.
                                // Recovery must refuse that case instead of dropping a promised record.
                                refused += 1;
                            }
                            Ok(recovered) => {
                                assert_recovery(
                                    &storage, recovered, mutation, completed, &chain, &case,
                                )
                                .await;
                            }
                        }
                        cases += 1;
                    }
                }
            }
        }
        assert!(cases > 0, "no write was torn");
        assert!(refused > 0, "no damaged published history was refused");
    });
}

async fn assert_recovery(
    storage: &SimStorage,
    mut recovered: PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
    completed: bool,
    chain: &BTreeMap<u64, Vec<u8>>,
    case: &str,
) {
    let checkpoint = recovered.checkpoint_op();
    let expected = match checkpoint {
        2 => Some(b"1,2"),
        7 => Some(b"1-7"),
        _ => None,
    };
    if let Some(expected) = expected {
        let file = storage
            .open(Path::new("/partition/materialized"), OpenMode::Read)
            .await
            .unwrap();
        assert_eq!(
            file.read(0, expected.len()).await.unwrap(),
            expected,
            "{case}"
        );
    }
    let valid_checkpoint = match mutation {
        Mutation::Checkpoint | Mutation::CheckpointBufferedTail => matches!(checkpoint, 0 | 2),
        Mutation::Reset if recovered.head() == 7 => checkpoint == 7,
        Mutation::Append | Mutation::CertifyView | Mutation::Truncate | Mutation::Reset => {
            checkpoint == 0
        }
    };
    assert!(
        valid_checkpoint && checkpoint <= recovered.head(),
        "{case}: unexpected checkpoint {checkpoint}"
    );
    let head = recovered.head();
    match mutation {
        Mutation::Truncate => {
            assert!([2, 3].contains(&head), "{case}");
            if completed {
                assert_eq!(head, 2, "{case}");
            }
        }
        Mutation::Reset => {
            assert!([3, 7].contains(&head), "{case}");
            if completed {
                assert_eq!(head, 7, "{case}");
            }
        }
        Mutation::Checkpoint | Mutation::CheckpointBufferedTail => {
            let maximum = if matches!(mutation, Mutation::Checkpoint) {
                3
            } else {
                4
            };
            assert!((3..=maximum).contains(&head), "{case}");
            if completed {
                assert_eq!(checkpoint, 2, "{case}");
            }
        }
        Mutation::Append | Mutation::CertifyView => {
            assert!((3..=4).contains(&head), "{case}");
            if completed || recovered.certified_log_view() == Some(2) {
                assert_eq!(head, 4, "{case}");
            }
            if completed && matches!(mutation, Mutation::CertifyView) {
                assert_eq!(recovered.certified_log_view(), Some(2), "{case}");
            }
        }
    }
    let entries = recovered.take_recovered_prepares();
    let expected = chain
        .range(checkpoint..=head)
        .map(|(_, bytes)| bytes.as_slice());
    assert!(
        entries.iter().map(Message::as_slice).eq(expected),
        "{case}: recovered prepares differ from the retained chain at checkpoint {checkpoint}, head {head}"
    );
}

#[test]
fn given_an_unpublished_torn_append_when_reopening_should_keep_the_acknowledged_prefix() {
    block_on(async {
        let (probe, mut journal) = baseline().await;
        let entries = journal.prepares().await.unwrap();
        let last = bytemuck::checked::from_bytes::<PrepareHeader>(
            &entries.last().unwrap().as_slice()[..size_of::<PrepareHeader>()],
        );
        let fourth = prepare(4, last.checksum);
        probe.clear_trace();
        journal
            .append_buffered(fourth.deep_copy().into_frozen())
            .await
            .unwrap();
        let cut = probe
            .trace()
            .iter()
            .position(|op| *op == StorageOperation::Write)
            .expect("tail write");
        for crash in [Crash::Process, Crash::PowerLoss] {
            let (storage, mut wal) = baseline().await;
            storage.fail_at(cut, FaultMode::SilentTornWrite);
            wal.append_buffered(fourth.deep_copy().into_frozen())
                .await
                .unwrap();
            drop(wal);
            storage.writeback();
            storage.crash(crash);
            let restored =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .expect("unpublished tail is repairable");
            assert_eq!(restored.head(), 3);
            let held = restored.prepares().await.unwrap();
            assert!(
                held.iter()
                    .map(server_common::Message::as_slice)
                    .eq(entries.iter().map(server_common::Message::as_slice))
            );
        }
    });
}

/// A first failure at every I/O boundary of each mutation, a power loss,
/// then a second failure at every I/O boundary of the recovering open and
/// another power loss. The third open must preserve acknowledged history or
/// refuse a frontier whose installation silently wrote a partial slot.
#[test]
fn given_a_second_failure_while_recovering_a_wal_when_reopened_should_keep_acknowledged_history() {
    block_on(async {
        let chain = expected_chain();
        let mut cases = 0;
        for mutation in [
            Mutation::Append,
            Mutation::CertifyView,
            Mutation::Checkpoint,
            Mutation::Truncate,
            Mutation::Reset,
        ] {
            let (storage, mut journal) = baseline().await;
            storage.clear_trace();
            mutate(&storage, &mut journal, mutation).await.unwrap();
            let first_cuts = storage.trace().len();
            for cut in 0..first_cuts {
                for first in [FaultMode::Before, FaultMode::After] {
                    let (image, completed) = first_failure(mutation, cut, first.clone()).await;
                    let probe = image.fork();
                    drop(
                        PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            probe.clone(),
                        )
                        .await,
                    );
                    for (second_cut, operation) in probe.trace().into_iter().enumerate() {
                        for mode in modes_for(operation) {
                            for writeback in [false, true] {
                                let storage = image.fork();
                                storage.fail_at(second_cut, mode.clone());
                                drop(
                                    PartitionPrepareJournal::open_with_storage(
                                        Path::new(WAL),
                                        42,
                                        7,
                                        storage.clone(),
                                    )
                                    .await,
                                );
                                if writeback {
                                    storage.writeback();
                                }
                                storage.crash(Crash::PowerLoss);
                                let case = format!(
                                    "{mutation:?} cut {cut} {first:?}, second cut {second_cut} {mode:?} writeback={writeback}"
                                );
                                check_second_recovery(
                                    &storage, mutation, completed, &mode, &chain, &case,
                                )
                                .await;
                                cases += 1;
                            }
                        }
                    }
                }
            }
        }
        assert!(cases > 0, "no recovery was interrupted");
    });
}

async fn check_second_recovery(
    storage: &SimStorage,
    mutation: Mutation,
    completed: bool,
    mode: &FaultMode,
    chain: &BTreeMap<u64, Vec<u8>>,
    case: &str,
) {
    let path = Path::new(WAL).join(FRONTIER_FILE_NAME);
    let frontier = storage.open(&path, OpenMode::Read).await.unwrap();
    let length = frontier.length().await.unwrap();
    let slot = PARTITION_WAL_BLOCK_SIZE as u64;
    let result =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone()).await;
    if *mode == FaultMode::SilentTornWrite && length == slot + slot / 2 {
        let Err(error) = result else {
            panic!("{case}: accepted a partial second frontier slot");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{case}");
        assert_eq!(
            error.to_string(),
            "unknown partition WAL frontier size",
            "{case}"
        );
        return;
    }
    let recovered = result.unwrap_or_else(|error| panic!("{case}: {error}"));
    assert_recovery(storage, recovered, mutation, completed, chain, case).await;
}

async fn interrupted_install() -> SimStorage {
    let (storage, mut journal) = baseline().await;
    install_backup::begin_with_storage(Path::new(DIRECTORY), &BTreeSet::new(), &storage)
        .await
        .unwrap();
    replace(&storage, Path::new("/partition/state"), b"new")
        .await
        .unwrap();
    journal.reset(7, None).await.unwrap();
    drop(journal);
    storage.crash(Crash::PowerLoss);
    storage
}

/// A whole batch at offset `op - 1`, so every referenced body decodes as one.
fn referenced_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    owned_prepare(op, parent, op - 1)
}

async fn referenced_baseline() -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    let first = referenced_prepare(1, 0);
    let second = referenced_prepare(2, first.header().checksum);
    append_referenced(&storage, &mut journal, &first, 0, 0)
        .await
        .unwrap();
    append_referenced(&storage, &mut journal, &second, 0, 1)
        .await
        .unwrap();
    (storage, journal)
}

async fn append_referenced(
    storage: &SimStorage,
    journal: &mut PartitionPrepareJournal<SimStorage>,
    prepare: &Message<PrepareHeader>,
    generation: u64,
    start_offset: u64,
) -> io::Result<()> {
    let body = &prepare.as_slice()[size_of::<PrepareHeader>()..];
    let path = Path::new(DIRECTORY).join(format!("{start_offset:020}.log"));
    let mut file = storage.open(&path, OpenMode::Create).await?;
    file.write(0, body.to_vec()).await?;
    file.sync().await?;
    let reference = SegmentReference {
        generation,
        start_offset,
        position: 0,
        length: body.len() as u64,
    };
    journal
        .append_batch_referenced_buffered(&[prepare.clone().into_frozen()], &[Some(reference)])
        .await?;
    journal.sync().await
}

async fn mutate_referenced(
    storage: &SimStorage,
    journal: &mut PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
) -> io::Result<()> {
    let first = referenced_prepare(1, 0);
    let second = referenced_prepare(2, first.header().checksum);
    match mutation {
        Mutation::Append => {
            append_referenced(
                storage,
                journal,
                &referenced_prepare(3, second.header().checksum),
                0,
                2,
            )
            .await
        }
        Mutation::CertifyView => {
            journal
                .certify_log_view(2, 2, second.header().checksum)
                .await
        }
        Mutation::Checkpoint | Mutation::CheckpointBufferedTail => journal.checkpoint(2).await,
        Mutation::Truncate => journal.truncate_from(2).await,
        Mutation::Reset => journal.reset(7, None).await,
    }
}

async fn assert_referenced_recovery(
    journal: &PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
    completed: bool,
    context: &str,
) {
    match mutation {
        Mutation::Append => {
            assert!((2..=3).contains(&journal.head()), "{context}");
            if completed {
                assert_eq!(journal.head(), 3, "{context}");
            }
        }
        Mutation::Truncate => {
            assert!((1..=2).contains(&journal.head()), "{context}");
            if completed {
                assert_eq!(journal.head(), 1, "{context}");
            }
        }
        Mutation::Reset => {
            assert!([2, 7].contains(&journal.head()), "{context}");
            if completed {
                assert_eq!(journal.head(), 7, "{context}");
            }
        }
        Mutation::Checkpoint | Mutation::CheckpointBufferedTail => {
            assert_eq!(journal.head(), 2, "{context}");
            assert!([0, 2].contains(&journal.checkpoint_op()), "{context}");
            if completed {
                assert_eq!(journal.checkpoint_op(), 2, "{context}");
            }
        }
        Mutation::CertifyView => {
            assert_eq!(journal.head(), 2, "{context}");
            if completed {
                assert_eq!(journal.certified_log_view(), Some(2), "{context}");
            }
        }
    }
    let first = referenced_prepare(1, 0);
    let second = referenced_prepare(2, first.header().checksum);
    let third = referenced_prepare(3, second.header().checksum);
    let expected = [first, second, third];
    let recovered = journal.prepares().await.unwrap();
    let expected_ops: Vec<_> = if matches!(mutation, Mutation::Reset) && journal.head() == 7 {
        assert_eq!(journal.checkpoint_op(), 7, "{context}");
        Vec::new()
    } else if matches!(mutation, Mutation::Checkpoint) && journal.checkpoint_op() == 2 {
        vec![2]
    } else {
        assert_eq!(journal.checkpoint_op(), 0, "{context}");
        (1..=journal.head()).collect()
    };
    assert_eq!(
        recovered
            .iter()
            .map(|entry| entry.header().op)
            .collect::<Vec<_>>(),
        expected_ops,
        "{context}",
    );
    assert_eq!(
        journal.size_bytes(),
        (recovered.len() * PARTITION_WAL_BLOCK_SIZE) as u64,
        "{context}"
    );
    for entry in recovered {
        let index = usize::try_from(entry.header().op - 1).unwrap();
        assert_eq!(entry.as_slice(), expected[index].as_slice(), "{context}");
    }
}

async fn mutate(
    storage: &SimStorage,
    journal: &mut PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
) -> io::Result<()> {
    match mutation {
        Mutation::Append => {
            let entries = journal.prepares().await?;
            let last = bytemuck::checked::from_bytes::<PrepareHeader>(
                &entries.last().unwrap().as_slice()[..size_of::<PrepareHeader>()],
            );
            journal
                .append(prepare(4, last.checksum).into_frozen())
                .await
        }
        Mutation::CertifyView => {
            let entries = journal.prepares().await?;
            let last = bytemuck::checked::from_bytes::<PrepareHeader>(
                &entries.last().unwrap().as_slice()[..size_of::<PrepareHeader>()],
            );
            let next = prepare(4, last.checksum);
            let checksum = next.header().checksum;
            journal.append_buffered(next.into_frozen()).await?;
            journal.certify_log_view(2, 4, checksum).await
        }
        Mutation::Checkpoint => {
            replace(storage, Path::new("/partition/materialized"), b"1,2").await?;
            journal.checkpoint(2).await
        }
        Mutation::CheckpointBufferedTail => {
            let entries = journal.prepares().await?;
            let last = bytemuck::checked::from_bytes::<PrepareHeader>(
                &entries.last().unwrap().as_slice()[..size_of::<PrepareHeader>()],
            );
            journal
                .append_buffered(prepare(4, last.checksum).into_frozen())
                .await?;
            replace(storage, Path::new("/partition/materialized"), b"1,2").await?;
            journal.checkpoint(2).await
        }
        Mutation::Truncate => journal.truncate_from(3).await,
        Mutation::Reset => {
            replace(storage, Path::new("/partition/materialized"), b"1-7").await?;
            journal.reset(7, None).await
        }
    }
}

async fn install(
    storage: &SimStorage,
    journal: &mut PartitionPrepareJournal<SimStorage>,
) -> io::Result<()> {
    install_backup::begin_with_storage(Path::new(DIRECTORY), &BTreeSet::new(), storage).await?;
    replace(storage, Path::new("/partition/state"), b"new").await?;
    for path in MATERIALIZED_FILES {
        replace(storage, Path::new(path), b"new").await?;
    }
    journal.reset(7, None).await?;
    install_backup::finish_with_storage(Path::new(DIRECTORY), storage).await
}

/// Every prepare the baseline and its mutations write, by op.
fn expected_chain() -> BTreeMap<u64, Vec<u8>> {
    let mut parent = 0;
    let mut chain = BTreeMap::new();
    for op in 1..=4 {
        let prepare = prepare(op, parent);
        parent = prepare.header().checksum;
        chain.insert(op, prepare.into_frozen().as_slice().to_vec());
    }
    chain
}

/// The baseline with `mutation` failed at its `cut`th operation and a
/// power loss after it, and whether the mutation completed.
async fn first_failure(mutation: Mutation, cut: usize, mode: FaultMode) -> (SimStorage, bool) {
    let (storage, mut journal) = baseline().await;
    storage.fail_at(cut, mode);
    let completed = mutate(&storage, &mut journal, mutation).await.is_ok();
    drop(journal);
    storage.crash(Crash::PowerLoss);
    (storage, completed)
}

#[test]
fn given_directory_writeback_failure_when_syncing_existing_handle_should_report_error_once() {
    block_on(async {
        let storage = SimStorage::default();
        let dir = Path::new("/dir-writeback");
        storage.create_directories(dir).await.unwrap();
        storage.sync_directory(Path::new("/")).await.unwrap();
        let handle = storage.open(dir, OpenMode::Read).await.unwrap();
        let mut child = storage
            .open(&dir.join("entry"), OpenMode::Create)
            .await
            .unwrap();
        child.write(0, b"data".to_vec()).await.unwrap();
        storage.fail_writeback_keeping_cache();
        assert!(
            handle.sync_all().await.is_err(),
            "existing directory handle must report the writeback error once"
        );
        assert!(
            handle.sync_all().await.is_ok(),
            "subsequent sync on the same handle must not re-report the consumed error"
        );
    });
}

#[test]
fn given_post_rename_install_crash_and_writeback_failure_when_appending_and_losing_power_should_keep_append()
 {
    block_on(async {
        let (probe, mut probe_journal) = baseline().await;
        probe.clear_trace();
        install(&probe, &mut probe_journal).await.unwrap();
        let finish_rename = probe
            .trace()
            .iter()
            .rposition(|op| *op == StorageOperation::Rename)
            .unwrap();

        let (storage, mut journal) = baseline().await;
        storage.clear_trace();
        storage.fail_at(finish_rename, FaultMode::After);
        let _ = install(&storage, &mut journal).await;
        drop(journal);
        // Simulate process crash right after `rename(.install-backup, .install-retired)`
        // (bypassing the restore branch), paired with a directory writeback failure
        // that leaves `.install-retired` only in cache while `.install-backup` stays on disk.
        storage.crash(Crash::Process);
        storage.fail_writeback_keeping_cache();

        // Recovery must NOT trust the cached retirement without durable evidence.
        install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
            .await
            .unwrap();

        // Now perform a new acknowledged append and suffer sudden power loss.
        let append_path = Path::new("/partition/state");
        replace(&storage, append_path, b"acked-append")
            .await
            .unwrap();
        storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
        storage.crash(Crash::PowerLoss);

        // On reboot from stable storage, recovery must NOT restore the stale backup
        // over the acknowledged append.
        install_backup::recover_with_storage(Path::new(DIRECTORY), &storage)
            .await
            .unwrap();
        let state = storage.open(append_path, OpenMode::Read).await.unwrap();
        let len = usize::try_from(state.length().await.unwrap()).unwrap();
        assert_eq!(
            state.read(0, len).await.unwrap(),
            b"acked-append",
            "stale install backup rolled back an acknowledged append after power loss"
        );
    });
}

#[test]
fn given_failed_parent_sync_during_partition_removal_when_retried_and_losing_power_should_never_expose_partial_dir()
 {
    block_on(async {
        let storage = SimStorage::default();
        let dir = Path::new("/partitions/0");
        storage.create_directories(dir).await.unwrap();
        let seg0 = dir.join("00000000000000000000.log");
        let seg1 = dir.join("00000000000000000005.log");
        replace(&storage, &seg0, b"first").await.unwrap();
        replace(&storage, &seg1, b"second").await.unwrap();
        storage.sync_directory(dir).await.unwrap();
        storage
            .sync_directory(Path::new("/partitions"))
            .await
            .unwrap();

        // First attempt renames `/partitions/0` -> `/partitions/0.removing`,
        // then fails the parent directory sync before unlinking any inner file.
        storage
            .fail_next(StorageOperation::DirectorySync, FaultMode::Before)
            .unwrap();
        assert!(
            partitions::remove_partition_dir_with_storage(&storage, "/partitions/0")
                .await
                .is_err()
        );

        // Retry after the failed parent sync: pause after the first RemoveTree
        // (which only lists children), then fail the second RemoveTree (which
        // unlinks one inner segment) with FaultMode::After. Syncing the
        // `.removing` directory inode simulates the OS flushing the inner
        // unlink before `/partitions` was synced: without the parent sync
        // barrier before unlinking, power loss would resurrect `/partitions/0`
        // missing one of its segment files.
        let removing = Path::new("/partitions/0.removing");
        storage.pause_next(StorageOperation::RemoveTree, StoragePhase::BeforeCompletion);
        let mut retry = Box::pin(partitions::remove_partition_dir_with_storage(
            &storage,
            "/partitions/0",
        ));
        assert!(
            futures::poll!(&mut retry).is_pending(),
            "first RemoveTree step should pause before listing completes"
        );
        storage
            .fail_next(StorageOperation::RemoveTree, FaultMode::After)
            .unwrap();
        storage.resume();
        assert!(retry.await.is_err());
        let rem0 = removing.join("00000000000000000000.log");
        let rem1 = removing.join("00000000000000000005.log");
        assert!(
            storage.exists(&rem0).await.unwrap() != storage.exists(&rem1).await.unwrap(),
            "second RemoveTree step must have unlinked exactly one segment inside .removing"
        );
        storage.sync_directory(removing).await.unwrap();
        storage.crash(Crash::PowerLoss);

        if storage.exists(dir).await.unwrap() {
            assert!(
                storage.exists(&seg0).await.unwrap() && storage.exists(&seg1).await.unwrap(),
                "power loss exposed a partially deleted live partition directory"
            );
        }
    });
}

#[test]
fn given_sparse_wal_with_buffered_append_when_truncating_above_head_should_survive_power_loss() {
    block_on(async {
        const OTHER_LOG_CHECKSUM: u128 = 0x51a7_4000;
        let storage = storage_for_partition().await;
        let options = journal::partition_journal::WalOpenOptions {
            sparse: true,
            ..journal::partition_journal::WalOpenOptions::default()
        };
        let mut journal = PartitionPrepareJournal::open_with_options(
            Path::new(WAL),
            42,
            7,
            storage.clone(),
            options,
        )
        .await
        .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare(3, second.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal
            .certify_log_view(3, 4, OTHER_LOG_CHECKSUM)
            .await
            .unwrap();
        journal.append_buffered(second.into_frozen()).await.unwrap();
        assert_eq!(journal.durable_op(), 1);

        journal.truncate_from(4).await.unwrap();
        assert_eq!(journal.durable_op(), 2);
        assert_eq!(journal.certified_prefix(), Some((3, 3)));
        drop(journal);

        storage.crash(Crash::PowerLoss);
        let mut reopened = PartitionPrepareJournal::open_with_options(
            Path::new(WAL),
            42,
            7,
            storage.clone(),
            options,
        )
        .await
        .expect("frontier published by sparse truncate_from must survive power loss");
        assert_eq!(reopened.head(), 2);
        assert_eq!(reopened.durable_op(), 2);
        assert_eq!(reopened.certified_prefix(), Some((3, 3)));
        assert_eq!(reopened.take_recovered_prepares().len(), 2);

        // Also verify discard_unacknowledged_tail syncs buffered records before
        // publishing a capped prefix certificate.
        reopened
            .certify_log_view(4, 6, OTHER_LOG_CHECKSUM)
            .await
            .unwrap();
        reopened.truncate_from(6).await.unwrap();
        assert_eq!(reopened.certified_prefix(), Some((4, 5)));
        reopened.append_buffered(third.into_frozen()).await.unwrap();
        assert_eq!(reopened.durable_op(), 2);
        reopened.discard_unacknowledged_tail(5).await.unwrap();
        assert_eq!(reopened.durable_op(), 3);
        assert_eq!(reopened.certified_prefix(), Some((4, 4)));
        drop(reopened);

        storage.crash(Crash::PowerLoss);
        let mut reopened =
            PartitionPrepareJournal::open_with_options(Path::new(WAL), 42, 7, storage, options)
                .await
                .expect(
                    "frontier published by discard_unacknowledged_tail must survive power loss",
                );
        assert_eq!(reopened.head(), 3);
        assert_eq!(reopened.durable_op(), 3);
        assert_eq!(reopened.certified_prefix(), Some((4, 4)));
        assert_eq!(reopened.take_recovered_prepares().len(), 3);
    });
}

#[test]
fn given_unremovable_removing_dir_when_creating_partition_hierarchy_should_log_and_continue() {
    block_on(async {
        let storage = SimStorage::default();
        let config = crate::FileBackedConfig::default().partitions_config();
        let live_path = config.get_partition_path(1, 1, 0);
        let removing_path = format!("{live_path}.removing");
        storage
            .create_directories(Path::new(&removing_path))
            .await
            .unwrap();
        replace(
            &storage,
            &Path::new(&removing_path).join("stale.log"),
            b"stale",
        )
        .await
        .unwrap();

        storage
            .fail_next(StorageOperation::RemoveTree, FaultMode::Before)
            .unwrap();
        partitions::create_partition_file_hierarchy_with_storage(&storage, 1, 1, 0, &config)
            .await
            .expect("failed .removing sweep must not abort live partition creation");
        assert!(storage.exists(Path::new(&live_path)).await.unwrap());
    });
}
