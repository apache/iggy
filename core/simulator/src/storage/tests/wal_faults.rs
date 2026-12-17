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
                            let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone()).await.unwrap_or_else(|error| {
                                panic!("{mutation:?} cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}: {error}");
                            });
                            assert_recovery(&storage, &recovered, mutation, completed).await;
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
                                assert_head(&storage, &recovered, mutation, completed, &case).await;
                                let mut surfaced = BTreeSet::new();
                                for entry in recovered.prepares().await.unwrap() {
                                    let header = bytemuck::checked::from_bytes::<PrepareHeader>(
                                        &entry.as_slice()[..size_of::<PrepareHeader>()],
                                    );
                                    assert!(
                                        surfaced.insert(header.op),
                                        "{case}: duplicate op {}",
                                        header.op
                                    );
                                    assert_eq!(
                                        chain.get(&header.op).map(Vec::as_slice),
                                        Some(entry.as_slice()),
                                        "{case}: recovery surfaced a torn op {}",
                                        header.op
                                    );
                                }
                                let through = match mutation {
                                    Mutation::Truncate => 2,
                                    Mutation::Append | Mutation::CertifyView if completed => 4,
                                    Mutation::Append
                                    | Mutation::CertifyView
                                    | Mutation::Checkpoint
                                    | Mutation::CheckpointBufferedTail
                                    | Mutation::Reset => 3,
                                };
                                for op in recovered.checkpoint_op() + 1..=through {
                                    assert!(
                                        surfaced.contains(&op),
                                        "{case}: acknowledged op {op} disappeared"
                                    );
                                }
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

async fn assert_head(
    storage: &SimStorage,
    recovered: &PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
    completed: bool,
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
    match mutation {
        Mutation::Truncate => {
            assert!([2, 3].contains(&recovered.head()), "{case}");
        }
        Mutation::Reset => {
            assert!([3, 7].contains(&recovered.head()), "{case}");
        }
        Mutation::Checkpoint => {
            assert_eq!(recovered.head(), 3, "{case}");
        }
        Mutation::Append | Mutation::CertifyView if completed => {
            assert_eq!(recovered.head(), 4, "{case}");
        }
        Mutation::Append | Mutation::CheckpointBufferedTail | Mutation::CertifyView => {
            assert!((3..=4).contains(&recovered.head()), "{case}");
        }
    }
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
                                check_second_recovery(&storage, mutation, completed, &mode, &case)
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
    assert_recovery(storage, &recovered, mutation, completed).await;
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

async fn referenced_baseline() -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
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
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    match mutation {
        Mutation::Append => {
            append_referenced(
                storage,
                journal,
                &prepare(3, second.header().checksum),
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
    let first = prepare(1, 0);
    let second = prepare(2, first.header().checksum);
    let third = prepare(3, second.header().checksum);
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

/// The buffered record is acknowledged by nothing, so recovery may keep or drop
/// it. Refusing the open is the failure this covers.
fn assert_buffered_tail_checkpoint(journal: &PartitionPrepareJournal<SimStorage>, completed: bool) {
    assert!((3..=4).contains(&journal.head()));
    assert!([0, 2].contains(&journal.checkpoint_op()));
    if completed {
        assert_eq!(journal.checkpoint_op(), 2);
    }
}

async fn assert_recovery(
    storage: &SimStorage,
    journal: &PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
    completed: bool,
) {
    match mutation {
        Mutation::Append => {
            assert!((3..=4).contains(&journal.head()));
            if completed {
                assert_eq!(journal.head(), 4);
            }
        }
        Mutation::CertifyView => {
            assert!((3..=4).contains(&journal.head()));
            if completed {
                assert_eq!(journal.certified_log_view(), Some(2));
            }
            if journal.certified_log_view() == Some(2) {
                assert_eq!(journal.head(), 4);
            }
        }
        Mutation::CheckpointBufferedTail => assert_buffered_tail_checkpoint(journal, completed),
        Mutation::Checkpoint => {
            assert_eq!(journal.head(), 3);
            assert!([0, 2].contains(&journal.checkpoint_op()));
            if journal.checkpoint_op() == 2 {
                assert_eq!(
                    storage
                        .open(Path::new("/partition/materialized"), OpenMode::Read)
                        .await
                        .unwrap()
                        .read(0, 3)
                        .await
                        .unwrap(),
                    b"1,2"
                );
            }
            if completed {
                assert_eq!(journal.checkpoint_op(), 2);
            }
        }
        Mutation::Truncate => {
            assert!([2, 3].contains(&journal.head()));
            if completed {
                assert_eq!(journal.head(), 2);
            }
        }
        Mutation::Reset => {
            assert!([3, 7].contains(&journal.head()));
            if journal.head() == 7 {
                assert_eq!(journal.checkpoint_op(), 7);
                assert_eq!(
                    storage
                        .open(Path::new("/partition/materialized"), OpenMode::Read)
                        .await
                        .unwrap()
                        .read(0, 3)
                        .await
                        .unwrap(),
                    b"1-7"
                );
            }
            if completed {
                assert_eq!(journal.head(), 7);
            }
        }
    }
    let entries = journal.prepares().await.unwrap();
    assert_eq!(
        entries.len() as u64,
        journal.head() - journal.checkpoint_op()
            + u64::from(
                matches!(
                    mutation,
                    Mutation::Checkpoint | Mutation::CheckpointBufferedTail
                ) && journal.checkpoint_op() > 0,
            )
    );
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
