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

use std::time::Duration;

use journal::partition_journal::PARTITION_WAL_BYTES_MAX;
use partitions::SimulatedWriterProcess;

use super::*;
use crate::executor::TimerHandle;

const LARGE_BATCH_BYTES: usize = 1024 * 1024;

#[test]
fn given_tail_pages_reached_disk_when_power_loss_then_recovery_should_not_surface_a_holed_record() {
    block_on(async {
        let storage = storage_for_partition().await;
        let mut journal =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        journal.append(first.clone().into_frozen()).await.unwrap();
        let second = prepare(2, first.header().checksum);
        journal
            .append_buffered(second.clone().into_frozen())
            .await
            .unwrap();
        drop(journal);

        // The durable first record fills the blocks below `header_page`; the
        // buffered second one starts there and runs to the end of the file.
        let header_page = record_blocks(&first);
        let data = Path::new("/partition/wal/prepares-0.wal");
        let cached = read_all(&storage, data).await;
        assert_eq!(
            cached.len(),
            (header_page + record_blocks(&second)) * PARTITION_WAL_BLOCK_SIZE
        );
        let hole =
            header_page * PARTITION_WAL_BLOCK_SIZE..(header_page + 1) * PARTITION_WAL_BLOCK_SIZE;
        assert!(cached[hole.clone()].iter().any(|byte| *byte != 0));

        // Background writeback preserved the later pages of the buffered record
        // and left its first page dirty. `writeback()` cannot express this,
        // which is why `segment_recovery.rs` documents a byte-zero walk that
        // nothing exercises.
        storage.writeback_from_page(PARTITION_WAL_BLOCK_SIZE, header_page + 1);
        storage.crash(Crash::PowerLoss);

        let survived = read_all(&storage, data).await;
        assert_eq!(survived.len(), cached.len());
        assert!(
            survived[hole.clone()].iter().all(|byte| *byte == 0),
            "the record's first page reached stable storage, so there is no hole to recover across"
        );
        assert_eq!(
            survived[hole.end..],
            cached[hole.end..],
            "the record's later pages were lost too, so this is a short tail rather than a hole"
        );

        let recovered =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert!(
            !recovered.contains(second.header()),
            "a record whose first page never reached stable storage was surfaced as recovered"
        );
        assert_eq!(
            recovered.head(),
            1,
            "recovery advanced its head over a page-level hole"
        );
    });
}

#[test]
fn given_a_silent_short_write_when_recovering_then_the_record_should_be_refused() {
    block_on(async {
        let storage = storage_for_partition().await;
        let mut journal =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        let first = prepare(1, 0);
        journal.append(first.clone().into_frozen()).await.unwrap();

        let second = prepare(2, first.header().checksum);
        storage.clear_trace();
        // The device completes a half-written record and reports success. Only
        // the record checksum can refuse it; `TornWrite` always returns an
        // error, so no existing case reaches this path.
        storage.fail_at(0, FaultMode::SilentTornWrite);
        journal
            .append(second.clone().into_frozen())
            .await
            .expect("a silent short write is reported as success");
        drop(journal);
        storage.crash(Crash::PowerLoss);

        // The record was acknowledged before its bytes were lost, so refusing to
        // open is the correct answer. Nothing could assert that before, because
        // `TornWrite` reports the short write and the append fails instead.
        let Err(error) =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage).await
        else {
            panic!("a WAL missing acknowledged bytes opened successfully");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("lost acknowledged bytes"),
            "unexpected refusal: {error}"
        );
        let _ = first;
    });
}

#[test]
fn given_a_failed_writeback_when_checkpointing_then_wal_history_should_not_be_reclaimed() {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let path = Path::new("/partition/materialized");
        let mut writer = storage.open(path, OpenMode::Create).await.unwrap();
        writer.write(0, b"committed".to_vec()).await.unwrap();
        let barrier = FileSyncBarrier::from_file(path, writer);

        // The device drops the dirty pages before the checkpoint's barrier. The
        // writer that issued them is the only handle told; the descriptor
        // `checkpoint_files` opens afterwards samples errseq past the failure
        // and reports a successful barrier over bytes that are already gone.
        storage.fail_writeback(path).unwrap();
        persistence.checkpoint_files(
            4,
            vec![path.to_path_buf()],
            vec![Path::new(DIRECTORY).to_path_buf()],
            vec![barrier],
        );
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;

        assert!(
            persistence.failure().is_some(),
            "a checkpoint reported success over materialized bytes the device dropped"
        );
        assert_eq!(persistence.checkpoint_op(), 0);
        storage.crash(Crash::PowerLoss);
        let recovered =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(
            recovered.checkpoint_op(),
            0,
            "WAL history was reclaimed although its materialization never reached stable storage"
        );
        assert_eq!(recovered.head(), 4);
    });
}

#[test]
fn given_multiple_writers_for_one_checkpoint_file_when_one_has_not_observed_the_writeback_failure_then_wal_history_should_not_be_reclaimed()
 {
    block_on(async {
        let (storage, persistence) = queued_batch(4).await;
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;
        let path = Path::new("/partition/materialized");
        let mut first_writer = storage.open(path, OpenMode::Create).await.unwrap();
        first_writer.write(0, b"first".to_vec()).await.unwrap();
        let mut second_writer = storage.open(path, OpenMode::ReadWrite).await.unwrap();
        second_writer.write(5, b"second".to_vec()).await.unwrap();

        storage.fail_writeback(path).unwrap();
        // Consuming the inode error through one file description must not let
        // checkpoint skip another writer that still has the error pending.
        assert!(first_writer.sync().await.is_err());
        let barriers = vec![
            FileSyncBarrier::from_file(path, first_writer),
            FileSyncBarrier::from_file(path, second_writer),
        ];
        persistence.checkpoint_files(
            4,
            vec![path.to_path_buf()],
            vec![Path::new(DIRECTORY).to_path_buf()],
            barriers,
        );
        assert!(persistence.start());
        Rc::clone(&persistence).run().await;

        assert!(persistence.failure().is_some());
        assert_eq!(persistence.checkpoint_op(), 0);
        storage.crash(Crash::PowerLoss);
        let recovered =
            PartitionPrepareJournal::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        assert_eq!(recovered.checkpoint_op(), 0);
        assert_eq!(recovered.head(), 4);
    });
}

#[test]
fn given_sim_storage_when_opening_persistence_then_the_writer_lease_should_be_taken() {
    block_on(async {
        let storage = storage_for_partition().await;
        // Without a `writer_identity`, `PartitionPersistence::open_with_capacity`
        // sets `lease = None`, so WRITERS, the interrupted fence and the drain
        // timeout have no coverage in any simulator test.
        assert!(
            DurableStorage::writer_identity(&storage, Path::new(DIRECTORY))
                .unwrap()
                .is_some(),
            "simulator storage reports no writer identity, so every fault test runs without a lease"
        );
        let (persistence, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        persistence.retire();
    });
}

#[test]
fn given_an_interrupted_writer_when_the_process_restarts_then_the_partition_should_reopen() {
    block_on(async {
        let (storage, persistence) = queued_batch(1).await;
        storage.pause_writes();
        assert!(persistence.start());
        let mut writer = Box::pin(Rc::clone(&persistence).run());
        assert!(poll!(&mut writer).is_pending());
        // Cancelling the writer mid-mutation leaves its lease interrupted, a
        // fence only the death of the process holding it may lift.
        drop(writer);
        storage.resume();
        drop(persistence);
        let interrupted = storage
            .writer_identity(Path::new(DIRECTORY))
            .unwrap()
            .unwrap();
        assert!(SimulatedWriterProcess::registered_for_test(&interrupted));
        let fork = storage.fork();
        let (fork_writer, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, fork.clone())
                .await
                .unwrap();
        let fenced =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone()).await;
        assert!(
            fenced.is_err_and(|error| error.to_string().contains("requires process restart")),
            "an interrupted writer did not fence the partition within the same process"
        );

        storage.crash(Crash::Process);
        assert!(
            !SimulatedWriterProcess::registered_for_test(&interrupted),
            "the interrupted writer outlived its simulated process"
        );
        assert!(
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, fork)
                .await
                .is_err_and(|error| error.kind() == io::ErrorKind::AlreadyExists),
            "crashing the original process released the fork's active writer"
        );
        drop(fork_writer);
        let reopened =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone()).await;
        assert!(
            reopened.is_ok(),
            "the simulated restart kept the interrupted writer's identity, so the partition can never reopen: {:?}",
            reopened.err()
        );
    });
}

#[test]
fn given_large_bodies_when_appending_then_wal_records_should_coalesce_into_one_barrier_group() {
    block_on(async {
        const PREPARES: u64 = 8;
        let metrics = large_body_batch_metrics(PREPARES).await;
        assert_eq!(metrics.batched_prepares, PREPARES);
        // Under segment references a record occupies one 4 KiB extent, so all
        // eight fit far inside the group-commit WAL byte budget.
        assert_eq!(
            metrics.completed_batches,
            1,
            "{PREPARES} prepares paid {} barrier groups for {} bytes of WAL extent",
            metrics.completed_batches,
            PREPARES * PARTITION_WAL_BLOCK_SIZE as u64
        );
    });
}

#[test]
fn given_segment_body_work_exceeds_the_limit_when_appending_then_the_batch_should_split() {
    block_on(async {
        const PREPARES: u64 = 9;
        let metrics = large_body_batch_metrics(PREPARES).await;
        assert_eq!(metrics.batched_prepares, PREPARES);
        assert_eq!(metrics.completed_batches, 2);
    });
}

async fn large_body_batch_metrics(prepares: u64) -> PersistenceMetrics {
    let storage = storage_for_partition().await;
    let (persistence, _) =
        PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
            .await
            .unwrap();
    persistence.enable_segment_storage(
        SegmentPosition::default(),
        prepares * LARGE_BATCH_BYTES as u64,
        None,
    );
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    persistence.take_metrics();

    let mut parent = 0;
    for offset in 0..prepares {
        let prepare = owned_prepare_sized(offset + 1, parent, offset, LARGE_BATCH_BYTES);
        parent = prepare.header().checksum;
        persistence.append(prepare.into_frozen(), true).unwrap();
    }
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    persistence.take_metrics()
}

fn owned_prepare_sized(
    op: u64,
    parent: u128,
    offset: u64,
    batch_bytes: usize,
) -> Message<PrepareHeader> {
    let payload = vec![
        u8::try_from(op % 251).unwrap();
        batch_bytes - BATCH_HEADER_SIZE - BATCH_MESSAGE_HEADER_SIZE
    ];
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader {
            id: u128::from(op),
            payload_length: u32::try_from(payload.len()).unwrap(),
            ..Default::default()
        },
        payload: payload.into(),
        user_headers: None,
    });
    let mut batch =
        SendMessagesOwned::from_messages(IggyNamespace::new(0, 0, 42), &messages).unwrap();
    batch.header.base_offset = offset;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let mut body = vec![0; BATCH_HEADER_SIZE + batch.blob.len()];
    batch.header.encode_into(&mut body[..BATCH_HEADER_SIZE]);
    body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    assert_eq!(body.len(), batch_bytes);
    prepare_with_payload(op, parent, &body).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            header.checksum_body = 0;
            header.checksum = header.identity_checksum();
        },
    )
}

fn record_blocks(prepare: &Message<PrepareHeader>) -> usize {
    record_length(usize::try_from(prepare.header().size).unwrap()).unwrap()
        / PARTITION_WAL_BLOCK_SIZE
}

pub(super) async fn read_all(storage: &SimStorage, path: &Path) -> Vec<u8> {
    let file = storage.open(path, OpenMode::Read).await.unwrap();
    let length = usize::try_from(file.length().await.unwrap()).unwrap();
    file.read(0, length).await.unwrap()
}

#[test]
fn given_a_retired_writer_when_reacquiring_then_the_drain_wait_should_be_executor_agnostic() {
    block_on(async {
        let storage = storage_for_partition().await;
        let (first, _) =
            PartitionPersistence::open_with_storage(Path::new(WAL), 42, 7, storage.clone())
                .await
                .unwrap();
        first.append(prepare(1, 0).into_frozen(), true).unwrap();
        storage.pause_writes();
        assert!(first.start());
        let mut writer = Box::pin(Rc::clone(&first).run());
        assert!(poll!(&mut writer).is_pending());
        first.retire();

        let clock = TimerHandle::new();
        let timeout = Cell::new(Duration::ZERO);
        let open = || {
            PartitionPersistence::open_with_timer(
                Path::new(WAL),
                42,
                7,
                &storage,
                PARTITION_WAL_BYTES_MAX,
                false,
                |duration| {
                    timeout.set(duration);
                    clock.sleep(duration)
                },
            )
        };
        let mut reacquire = Box::pin(open());
        assert!(
            poll!(&mut reacquire).is_pending(),
            "a retired writer still mid-write must fence its replacement"
        );
        assert_eq!(clock.advance(timeout.get()).len(), 1);
        assert!(
            reacquire
                .await
                .is_err_and(|error| error.kind() == io::ErrorKind::TimedOut)
        );
        let mut reacquire = Box::pin(open());
        assert!(
            poll!(&mut reacquire).is_pending(),
            "timeout released the writer lease"
        );
        storage.resume();
        let (reacquired, ()) = futures::join!(reacquire, writer);
        let (new, _) = reacquired.unwrap_or_else(|error| {
            panic!("retired writer could not be replaced under a non-compio executor: {error}")
        });
        assert!(
            new.is_durable(prepare(1, 0).header()),
            "replacement must recover the write the retired writer finished"
        );
    });
}
