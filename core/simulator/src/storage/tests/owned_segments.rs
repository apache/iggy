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

async fn owned_journal_for_partition() -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), OWNED_BATCH_BYTES as u64, None)
        .await
        .unwrap();
    (storage, journal)
}

#[test]
fn segment_roll_during_wal_create_keeps_the_same_inode() {
    block_on(segment_roll_during_wal_open(StorageOperation::Create));
}

#[test]
fn segment_roll_during_wal_link_keeps_the_same_inode() {
    block_on(segment_roll_during_wal_open(StorageOperation::Link));
}

async fn segment_roll_during_wal_open(operation: StorageOperation) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), OWNED_BATCH_BYTES as u64, None)
        .await
        .unwrap();
    let first = owned_prepare(1, 0, 0);
    journal.append(first.clone().into_frozen()).await.unwrap();
    let second = owned_prepare(2, first.header().checksum, 1);
    let public = Path::new(DIRECTORY).join(format!("{:020}.log", 1));
    let retained = Path::new(WAL).join("segment-1-1.log");
    storage.pause_next(operation, StoragePhase::BeforeEffect);
    let mut append = Box::pin(journal.append(second.clone().into_frozen()));
    assert!(poll!(&mut append).is_pending());
    storage.resume();
    let roll_reader = storage.open(&public, OpenMode::CreateOrOpen).await.unwrap();
    append
        .await
        .expect("a concurrent segment roll must not fail the WAL append");
    {
        let state = storage.state.borrow();
        assert_eq!(
            state.lookup(&public).unwrap(),
            state.lookup(&retained).unwrap()
        );
        assert_eq!(
            roll_reader.inode,
            state.lookup(&public).unwrap(),
            "the WAL must retain the inode opened by the segment roll"
        );
    }
    assert_eq!(
        roll_reader.read(0, OWNED_BATCH_BYTES).await.unwrap(),
        second.as_slice()[size_of::<PrepareHeader>()..]
    );
    drop(journal);
    storage.crash(Crash::PowerLoss);
    let recovered =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    assert_eq!(recovered.durable_op(), 2);
    let actual = recovered.prepares().await.unwrap();
    for (actual, expected) in actual.iter().zip([first, second]) {
        assert_eq!(actual.as_slice(), expected.as_slice());
    }
    assert_eq!(actual.len(), 2);
    let state = storage.state.borrow();
    assert_eq!(
        state.lookup(&public).unwrap(),
        state.lookup(&retained).unwrap()
    );
}

#[test]
fn buffered_owned_rotations_publish_names_and_persist_offset_predecessors() {
    block_on(async {
        let checkpoint = Some(SegmentPosition::default());
        for persist_offset in [false, true] {
            let (storage, mut journal) = owned_journal_for_partition().await;
            let written_before: usize = storage.state.borrow().written_bytes.values().sum();
            let mut parent = 0;
            let mut prepares = Vec::new();
            for offset in 0..3 {
                let prepare = owned_prepare(offset + 1, parent, offset);
                parent = prepare.header().checksum;
                journal
                    .append_buffered(prepare.clone().into_frozen())
                    .await
                    .unwrap();
                prepares.push(prepare);
            }
            assert_eq!(journal.durable_op(), 0);
            assert_eq!(journal.size_bytes(), (3 * PARTITION_WAL_BLOCK_SIZE) as u64);
            assert_eq!(
                journal.retained_bytes(),
                3 * journal::partition_journal::record_length(prepares[0].as_slice().len()).unwrap()
                    as u64
            );
            let written_after: usize = storage.state.borrow().written_bytes.values().sum();
            assert_eq!(
                written_after - written_before,
                3 * (OWNED_BATCH_BYTES + PARTITION_WAL_BLOCK_SIZE),
                "each append writes one body and one metadata WAL record"
            );
            let mut segment_names = (0..prepares.len())
                .map(|offset| Path::new(DIRECTORY).join(format!("{offset:020}.log")))
                .collect::<Vec<_>>();
            if persist_offset {
                let offset = offset_prepare(4, parent);
                journal.append(offset.clone().into_frozen()).await.unwrap();
                prepares.push(offset);
                for prepare in &prepares[..3] {
                    let reference = journal.segment_reference(prepare.header()).unwrap();
                    let public =
                        Path::new(DIRECTORY).join(format!("{:020}.log", reference.start_offset));
                    let retained = Path::new(WAL).join(format!(
                        "segment-{}-{}.log",
                        reference.generation, reference.start_offset
                    ));
                    let state = storage.state.borrow();
                    let inode = state.lookup(&public).unwrap();
                    assert_eq!(inode, state.lookup(&retained).unwrap());
                    assert_eq!(state.written_bytes[&inode], OWNED_BATCH_BYTES);
                    segment_names.push(retained);
                }
            }
            drop(journal);
            storage.crash(Crash::PowerLoss);
            for name in segment_names {
                assert!(storage.exists(&name).await.unwrap());
            }
            let mut recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            assert_eq!(recovered.durable_op(), if persist_offset { 4 } else { 0 });
            assert_eq!(recovered.segment_checkpoint(), checkpoint);
            let actual = recovered.prepares().await.unwrap();
            if !persist_offset {
                assert!(actual.is_empty(), "buffered WAL persisted");
                continue;
            }
            assert_eq!(actual.len(), prepares.len());
            for (actual, expected) in actual.iter().zip(&prepares) {
                assert_eq!(actual.as_slice(), expected.as_slice());
            }
            recovered.checkpoint(2).await.unwrap();
            let retained_path = Path::new(DIRECTORY).join(format!("{:020}.log", 1));
            let reader = storage.open(&retained_path, OpenMode::Read).await.unwrap();
            for offset in 0..2 {
                storage
                    .remove_file(&Path::new(DIRECTORY).join(format!("{offset:020}.log")))
                    .await
                    .unwrap();
            }
            storage.sync_directory(Path::new(DIRECTORY)).await.unwrap();
            assert_eq!(
                reader.read(0, OWNED_BATCH_BYTES).await.unwrap(),
                prepares[1].as_slice()[size_of::<PrepareHeader>()..]
            );
            drop(recovered);
            storage.crash(Crash::PowerLoss);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            assert_eq!(recovered.checkpoint_op(), 2);
            let actual = recovered.prepares().await.unwrap();
            assert_eq!(actual.len(), prepares.len() - 1);
            for (actual, expected) in actual.iter().zip(&prepares[1..]) {
                assert_eq!(actual.as_slice(), expected.as_slice());
            }
        }
    });
}

fn offset_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    prepare(op, parent).transmute_header(|old, header: &mut PrepareHeader| {
        *header = old;
        header.operation = Operation::StoreConsumerOffset;
        header.checksum = header.identity_checksum();
    })
}

#[test]
fn persisted_offsets_wait_for_every_buffered_body_sync_and_fence_on_failure() {
    block_on(async {
        const MESSAGES: u64 = 3;
        for failed_body in [None, Some(0), Some(1), Some(2)] {
            let storage = storage_for_partition().await;
            let (persistence, _) =
                PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                    .await
                    .unwrap();
            persistence.enable_segment_storage(
                SegmentPosition::default(),
                OWNED_BATCH_BYTES as u64,
                None,
            );
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            let mut parent = 0;
            for offset in 0..MESSAGES {
                let prepare = owned_prepare(offset + 1, parent, offset);
                parent = prepare.header().checksum;
                persistence.append(prepare.into_frozen(), false).unwrap();
                assert!(persistence.start());
                Rc::clone(&persistence).run().await;
            }
            let offset = offset_prepare(MESSAGES + 1, parent);
            persistence
                .append(offset.clone().into_frozen(), true)
                .unwrap();
            storage.pause_file_syncs();
            assert!(persistence.start());
            let mut writer = Box::pin(Rc::clone(&persistence).run());
            assert!(poll!(&mut writer).is_pending());
            assert!(!persistence.is_durable(offset.header()));
            assert_eq!(persistence.durable_op(), 0);
            assert!(persistence.failure().is_none());
            if let Some(index) = failed_body {
                storage.fail_at(index, FaultMode::Before);
            }
            storage.resume();
            writer.await;
            assert_eq!(
                persistence.is_durable(offset.header()),
                failed_body.is_none()
            );
            assert_eq!(persistence.failure().is_some(), failed_body.is_some());
            if failed_body.is_some() {
                assert!(!persistence.start());
            }
            drop(persistence);
            storage.crash(Crash::PowerLoss);
            let recovered =
                PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
                    .await
                    .unwrap();
            // Each roll synced the body before it, and the WAL barrier runs
            // beside the body barriers, so the records before the last body
            // are on stable storage whichever body sync failed.
            assert_eq!(
                recovered.head(),
                if failed_body.is_none() {
                    MESSAGES + 1
                } else {
                    MESSAGES - 1
                }
            );
            assert_eq!(recovered.contains(offset.header()), failed_body.is_none());
        }
    });
}

#[test]
fn given_a_writer_fenced_by_a_failed_writeback_when_a_restart_keeps_its_tail_should_survive_power_loss()
 {
    block_on(async {
        const MESSAGES: u64 = 3;
        let storage = storage_for_partition().await;
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        persistence.enable_segment_storage(
            SegmentPosition::default(),
            OWNED_BATCH_BYTES as u64,
            None,
        );
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let mut parent = 0;
        for offset in 0..MESSAGES {
            let prepare = owned_prepare(offset + 1, parent, offset);
            parent = prepare.header().checksum;
            persistence.append(prepare.into_frozen(), false).unwrap();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
        }
        let offset = offset_prepare(MESSAGES + 1, parent);
        persistence
            .append(offset.clone().into_frozen(), true)
            .unwrap();
        storage.pause_file_syncs();
        assert!(persistence.start());
        let mut writer = Box::pin(Rc::clone(&persistence).run());
        assert!(poll!(&mut writer).is_pending());
        storage.fail_writeback_keeping_cache();
        storage.resume();
        writer.await;
        assert!(persistence.failure().is_some());
        assert!(!persistence.is_durable(offset.header()));
        drop(persistence);

        // The restarted process reads every record back from the cache.
        storage.crash(Crash::Process);
        let kept =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(kept.head(), MESSAGES + 1);
        drop(kept);

        // That open published them, so they must be on the device. A sync
        // through its new handles alone writes none of the clean pages.
        storage.crash(Crash::PowerLoss);
        let recovered = PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage)
            .await
            .unwrap();
        assert_eq!(recovered.head(), MESSAGES + 1);
        assert!(recovered.contains(offset.header()));
    });
}

#[test]
fn owned_segment_fault_sweep_preserves_acknowledged_bodies_and_checkpoint_bounds() {
    block_on(async {
        let mut cases = 0;
        for mutation in [
            Mutation::Append,
            Mutation::CertifyView,
            Mutation::Checkpoint,
            Mutation::Truncate,
            Mutation::Reset,
        ] {
            for buffered in [false, true] {
                let (storage, mut journal) = owned_segment_baseline(buffered).await;
                storage.clear_trace();
                mutate_owned_segments(&storage, &mut journal, mutation)
                    .await
                    .unwrap();
                let trace = storage.trace();
                for (cut, operation) in trace.iter().enumerate() {
                    for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                        for crash in [Crash::Process, Crash::PowerLoss] {
                            for writeback in [false, true] {
                                let (storage, mut journal) = owned_segment_baseline(buffered).await;
                                storage.fail_at(cut, mode.clone());
                                let completed =
                                    mutate_owned_segments(&storage, &mut journal, mutation)
                                        .await
                                        .is_ok();
                                drop(journal);
                                if writeback {
                                    storage.writeback();
                                }
                                storage.crash(crash);
                                let context = format!(
                                    "{mutation:?} buffered={buffered} cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                                );
                                let recovered = PartitionPrepareJournal::open_with_storage(
                                    Path::new(WAL),
                                    42,
                                    7,
                                    storage,
                                )
                                .await
                                .unwrap_or_else(|error| panic!("{context}: {error}"));
                                // A buffered record is back with the cache,
                                // and without it only if a barrier of the
                                // interrupted mutation covered it. A rollback
                                // issues one too, over the outgoing generation.
                                let baseline_heads = match (buffered, crash, writeback) {
                                    (true, Crash::PowerLoss, false) => 1..=2,
                                    _ => 2..=2,
                                };
                                assert_owned_segments(
                                    &recovered,
                                    mutation,
                                    baseline_heads,
                                    completed,
                                    &context,
                                )
                                .await;
                                cases += 1;
                            }
                        }
                    }
                }
            }
        }
        println!("owned segment fault cases: {cases}");
    });
}

/// What a process crash leaves of a journal with two buffered records, the
/// second of them rolled into a segment of its own.
async fn buffered_tail_after_process_crash() -> SimStorage {
    let (storage, mut journal) = owned_segment_baseline(true).await;
    let second = owned_prepare(2, owned_prepare(1, 0, 0).header().checksum, 1);
    journal
        .append_buffered(owned_prepare(3, second.header().checksum, 2).into_frozen())
        .await
        .unwrap();
    drop(journal);
    storage.crash(Crash::Process);
    storage
}

#[test]
fn given_a_kept_tail_when_the_recovering_open_crashes_at_any_io_boundary_should_recover_it_again() {
    block_on(async {
        let storage = buffered_tail_after_process_crash().await;
        storage.clear_trace();
        let journal =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(journal.head(), 3);
        drop(journal);
        let first = owned_prepare(1, 0, 0);
        let second = owned_prepare(2, first.header().checksum, 1);
        let third = owned_prepare(3, second.header().checksum, 2);
        let expected = [first, second, third];
        let mut cases = 0;
        for (cut, operation) in storage.trace().iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    for writeback in [false, true] {
                        let storage = buffered_tail_after_process_crash().await;
                        storage.fail_at(cut, mode.clone());
                        let completed = PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage.clone(),
                        )
                        .await
                        .is_ok();
                        if writeback {
                            storage.writeback();
                        }
                        storage.crash(crash);
                        let context = format!(
                            "cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                        );
                        let recovered = PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage,
                        )
                        .await
                        .unwrap_or_else(|error| panic!("{context}: {error}"));
                        // The interrupted open cut nothing, so the cache still
                        // holds the whole tail. Without the cache, what that
                        // open published stays, and op 1 always.
                        let lowest = if completed || crash == Crash::Process || writeback {
                            3
                        } else {
                            1
                        };
                        assert!(
                            (lowest..=3).contains(&recovered.head()),
                            "{context}: head {}",
                            recovered.head()
                        );
                        let prepares = recovered.prepares().await.unwrap();
                        assert_eq!(
                            prepares
                                .iter()
                                .map(|prepare| prepare.header().op)
                                .collect::<Vec<_>>(),
                            (recovered.checkpoint_op()..=recovered.head()).collect::<Vec<_>>(),
                            "{context}"
                        );
                        for prepare in &prepares {
                            let index = usize::try_from(prepare.header().op - 1).unwrap();
                            assert_eq!(prepare.as_slice(), expected[index].as_slice(), "{context}");
                        }
                        cases += 1;
                    }
                }
            }
        }
        println!("recovering open fault cases: {cases}");
    });
}

/// Batch stamps that age segment 0 out at op 3 and segment 2 out at op 5.
const AGED_STAMPS: [u64; 5] = [1_000, 1_050, 1_100, 1_199, 1_200];

const AGED_MAX_AGE: u64 = 100;

const AGED_SEGMENT_STARTS: [u64; 3] = [0, 2, 4];

#[test]
fn given_a_crash_anywhere_across_an_age_roll_when_replaying_should_roll_at_the_same_batches() {
    block_on(async {
        let prepares = aged_prepares();
        let (storage, mut journal) = aged_baseline(&prepares).await;
        storage.clear_trace();
        append_aged_from(&mut journal, &prepares, 2).await.unwrap();
        assert_eq!(aged_segment_starts(&journal), AGED_SEGMENT_STARTS);
        let trace = storage.trace();
        let mut cases = 0;
        for (cut, operation) in trace.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
                for crash in [Crash::Process, Crash::PowerLoss] {
                    for writeback in [false, true] {
                        let (storage, mut journal) = aged_baseline(&prepares).await;
                        storage.fail_at(cut, mode.clone());
                        let _ = append_aged_from(&mut journal, &prepares, 2).await;
                        drop(journal);
                        if writeback {
                            storage.writeback();
                        }
                        storage.crash(crash);
                        let context = format!(
                            "cut {cut} {operation:?} {mode:?} {crash:?} writeback={writeback}"
                        );
                        let mut recovered = PartitionPrepareJournal::open_with_storage(
                            Path::new(WAL),
                            42,
                            7,
                            storage,
                        )
                        .await
                        .unwrap_or_else(|error| panic!("{context}: {error}"));
                        let next = recovered.head() + 1;
                        append_aged_from(&mut recovered, &prepares, next)
                            .await
                            .unwrap_or_else(|error| panic!("{context}: {error}"));
                        assert_eq!(
                            aged_segment_starts(&recovered),
                            AGED_SEGMENT_STARTS,
                            "{context}"
                        );
                        cases += 1;
                    }
                }
            }
        }
        println!("aged segment fault cases: {cases}");
    });
}

fn aged_prepares() -> Vec<Message<PrepareHeader>> {
    let mut parent = 0;
    (1..)
        .zip(AGED_STAMPS)
        .map(|(op, stamp)| {
            let prepare = stamped_owned_prepare(op, parent, op - 1, stamp);
            parent = prepare.header().checksum;
            prepare
        })
        .collect()
}

/// A WAL that rolls by age, holding op 1 checkpointed.
async fn aged_baseline(
    prepares: &[Message<PrepareHeader>],
) -> (SimStorage, PartitionPrepareJournal<SimStorage>) {
    let storage = storage_for_partition().await;
    let mut journal =
        PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    journal
        .enable_segment_storage(
            SegmentPosition::default(),
            (16 * OWNED_BATCH_BYTES) as u64,
            Some(AGED_MAX_AGE),
        )
        .await
        .unwrap();
    journal
        .append(prepares[0].clone().into_frozen())
        .await
        .unwrap();
    journal.checkpoint(1).await.unwrap();
    (storage, journal)
}

async fn append_aged_from(
    journal: &mut PartitionPrepareJournal<SimStorage>,
    prepares: &[Message<PrepareHeader>],
    first_op: u64,
) -> io::Result<()> {
    for prepare in &prepares[usize::try_from(first_op - 1).unwrap()..] {
        journal.append(prepare.clone().into_frozen()).await?;
    }
    Ok(())
}

fn aged_segment_starts(journal: &PartitionPrepareJournal<SimStorage>) -> Vec<u64> {
    let mut starts: Vec<u64> = journal
        .written_segment_references(0)
        .map(|(_, reference)| reference.start_offset)
        .collect();
    starts.dedup();
    starts
}

async fn mutate_owned_segments(
    storage: &SimStorage,
    journal: &mut PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
) -> io::Result<()> {
    let first = owned_prepare(1, 0, 0);
    let second = owned_prepare(2, first.header().checksum, 1);
    match mutation {
        Mutation::Append => {
            journal
                .append(owned_prepare(3, second.header().checksum, 2).into_frozen())
                .await
        }
        Mutation::Checkpoint | Mutation::CheckpointBufferedTail => journal.checkpoint(2).await,
        Mutation::Truncate => journal.truncate_from(2).await,
        Mutation::CertifyView => {
            journal
                .certify_log_view(1, 2, second.header().checksum)
                .await
        }
        Mutation::Reset => {
            let public = Path::new(DIRECTORY).join(format!("{:020}.log", 0));
            storage.remove_file(&public).await?;
            storage
                .open(&public, OpenMode::Create)
                .await?
                .sync()
                .await?;
            storage.sync_directory(Path::new(DIRECTORY)).await?;
            journal
                .reset_with_segment_checkpoint(
                    2,
                    Some(second.header().checksum),
                    Some(second.into_frozen()),
                    SegmentPosition::default(),
                    (2 * OWNED_BATCH_BYTES) as u64,
                    None,
                    journal::partition_journal::SegmentBodies::Whole,
                )
                .await
        }
    }
}

async fn assert_owned_segments(
    journal: &PartitionPrepareJournal<SimStorage>,
    mutation: Mutation,
    baseline_heads: RangeInclusive<u64>,
    completed: bool,
    context: &str,
) {
    let first = owned_prepare(1, 0, 0);
    let second = owned_prepare(2, first.header().checksum, 1);
    let third = owned_prepare(3, second.header().checksum, 2);
    let expected = [first, second, third];
    let checkpoint = journal.segment_checkpoint().unwrap();
    let checkpointed = match mutation {
        Mutation::Checkpoint if journal.checkpoint_op() == 2 => 2,
        Mutation::Reset if journal.checkpoint_op() == 2 => 0,
        Mutation::Append
        | Mutation::CertifyView
        | Mutation::Checkpoint
        | Mutation::CheckpointBufferedTail
        | Mutation::Truncate
        | Mutation::Reset => 1,
    };
    assert_eq!(
        checkpoint,
        SegmentPosition {
            start_offset: 0,
            length: checkpointed * OWNED_BATCH_BYTES as u64,
            next_offset: checkpointed,
            first_timestamp: 0,
        },
        "{context}"
    );
    let expected_head = match mutation {
        Mutation::Append => 3,
        Mutation::Truncate => 1,
        Mutation::CertifyView
        | Mutation::Checkpoint
        | Mutation::CheckpointBufferedTail
        | Mutation::Reset => 2,
    };
    if completed {
        assert_eq!(journal.head(), expected_head, "{context}");
    }
    assert!(
        baseline_heads.contains(&journal.head()) || journal.head() == expected_head,
        "{context}"
    );
    if completed && matches!(mutation, Mutation::Checkpoint) {
        assert_eq!(checkpointed, 2, "{context}");
    }
    let prepares = journal.prepares().await.unwrap();
    let expected_ops: Vec<_> = (journal.checkpoint_op()..=journal.head()).collect();
    assert_eq!(
        prepares
            .iter()
            .map(|prepare| prepare.header().op)
            .collect::<Vec<_>>(),
        expected_ops,
        "{context}"
    );
    for prepare in &prepares {
        let index = usize::try_from(prepare.header().op - 1).unwrap();
        assert_eq!(prepare.as_slice(), expected[index].as_slice(), "{context}");
        assert!(
            journal.segment_reference(prepare.header()).is_some(),
            "{context}"
        );
    }
    assert_eq!(
        journal.size_bytes(),
        (prepares.len() * PARTITION_WAL_BLOCK_SIZE) as u64,
        "{context}"
    );
}
