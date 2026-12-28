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

use std::path::PathBuf;

use super::*;

const STAGED: &str = "/partition/staged";
const LIVE: &str = "/partition/live";

#[test]
fn given_a_live_file_when_borrowing_its_bytes_should_share_the_buffer_without_io() {
    block_on(async {
        let storage = storage_for_partition().await;
        let path = Path::new(LIVE);
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        file.write(0, b"segment".to_vec()).await.unwrap();
        storage.clear_trace();
        let bytes = storage.borrow_file(path).unwrap();
        let state = storage.state.borrow();
        let live = state.file(file.inode, file.epoch).unwrap();
        assert_eq!(bytes.as_ptr(), live.buffered.as_ptr());
        assert_eq!(&*bytes, b"segment");
        assert_eq!(state.trace, []);
    });
}

#[test]
fn given_a_live_directory_when_listing_visible_files_should_leave_the_fault_plan_untouched() {
    block_on(async {
        let storage = storage_for_partition().await;
        let directory = Path::new(DIRECTORY);
        let live = Path::new(LIVE);
        storage.open(live, OpenMode::Create).await.unwrap();
        storage.create_directory(Path::new(STAGED)).await.unwrap();
        storage
            .open(&Path::new(STAGED).join("nested"), OpenMode::Create)
            .await
            .unwrap();
        storage.fail_at(0, FaultMode::Before);
        assert_eq!(storage.visible_files(directory), [live.to_path_buf()]);
        assert_eq!(
            storage.visible_files(Path::new("/missing")),
            Vec::<PathBuf>::new()
        );
        assert_eq!(storage.trace(), []);
        assert!(storage.entries(directory).await.is_err());
    });
}

#[test]
fn given_a_buffered_read_when_reusing_a_buffer_should_copy_one_exact_range_per_operation() {
    block_on(async {
        let storage = storage_for_partition().await;
        let mut file = storage
            .open(Path::new(LIVE), OpenMode::Create)
            .await
            .unwrap();
        file.write(0, b"segment".to_vec()).await.unwrap();
        let buffer = b"previous".to_vec();
        let allocation = buffer.as_ptr();
        storage.clear_trace();
        let bytes = file.read_into(1, 3, buffer).await.unwrap();
        assert_eq!(bytes.as_ptr(), allocation);
        assert_eq!(bytes, b"egm");
        assert_eq!(storage.trace(), [StorageOperation::Read]);
        let error = file.read(1, 7).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(file.read(0, 0).await.unwrap(), b"");
        assert_eq!(
            storage.trace(),
            [StorageOperation::Read, StorageOperation::Read]
        );
    });
}

#[test]
fn given_a_paused_rename_when_the_process_dies_should_keep_only_applied_effects() {
    block_on(async {
        for phase in [StoragePhase::BeforeEffect, StoragePhase::BeforeCompletion] {
            let storage = storage_for_partition().await;
            let source = Path::new(STAGED);
            let target = Path::new(LIVE);
            replace(&storage, source, b"segment").await.unwrap();
            storage.pause_next(StorageOperation::Rename, phase);
            assert!(!storage.is_paused());
            let mut rename = Box::pin(storage.rename(source, target));
            assert!(poll!(&mut rename).is_pending());
            assert!(storage.is_paused());
            let applied = phase == StoragePhase::BeforeCompletion;
            assert_eq!(storage.exists(target).await.unwrap(), applied);
            let image = storage.fork();
            image.crash(Crash::Process);
            assert_eq!(image.exists(source).await.unwrap(), !applied);
            assert_eq!(image.exists(target).await.unwrap(), applied);

            // Only the first rename waits, even while the hold stays armed.
            let mut second = Box::pin(storage.rename(Path::new("/absent"), target));
            assert!(poll!(&mut second).is_ready());
            assert!(poll!(&mut rename).is_pending());
            if !applied {
                storage.pause_next(StorageOperation::Rename, StoragePhase::BeforeCompletion);
                assert!(poll!(&mut rename).is_pending());
                assert!(storage.exists(target).await.unwrap());
            }
            storage.resume();
            rename.await.unwrap();
            assert_eq!(storage.file_bytes(target).as_deref(), Some(&b"segment"[..]));
        }
    });
}

#[test]
fn given_a_cut_after_two_operations_when_rename_lands_should_park_until_replica_stop() {
    block_on(async {
        for crash in [Crash::Process, Crash::PowerLoss] {
            let storage = storage_for_partition().await;
            let source = Path::new(STAGED);
            let target = Path::new(LIVE);
            replace(&storage, source, b"segment").await.unwrap();
            storage.clear_trace();
            storage.cut_after(2, crash);
            assert!(storage.exists(source).await.unwrap());
            assert_eq!(storage.pending_crash(), None);
            let mut rename = Box::pin(storage.rename(source, target));
            assert!(poll!(&mut rename).is_pending());
            assert_eq!(storage.pending_crash(), Some(crash));
            storage.resume();
            assert!(poll!(&mut rename).is_pending());
            let mut barrier = Box::pin(storage.sync_directory(Path::new(DIRECTORY)));
            assert!(poll!(&mut barrier).is_pending());
            assert_eq!(
                storage.trace(),
                [StorageOperation::Exists, StorageOperation::Rename]
            );
            drop((rename, barrier));
            storage.crash(crash);
            assert_eq!(storage.pending_crash(), None);
            assert_eq!(
                storage.exists(target).await.unwrap(),
                crash == Crash::Process
            );
            assert_eq!(
                storage.exists(source).await.unwrap(),
                crash == Crash::PowerLoss
            );
        }
    });
}

#[test]
fn given_a_typed_fault_when_unrelated_operations_run_should_fail_only_the_next_match() {
    block_on(async {
        let storage = storage_for_partition().await;
        let source = Path::new(STAGED);
        let target = Path::new(LIVE);
        storage
            .fail_next(StorageOperation::Rename, FaultMode::After)
            .unwrap();
        storage.open(source, OpenMode::Create).await.unwrap();
        assert!(storage.rename(source, target).await.is_err());
        storage.rename(target, source).await.unwrap();
        assert!(storage.exists(source).await.unwrap());
    });
}

#[test]
fn given_an_armed_torn_write_when_targeting_a_sync_or_index_should_preserve_the_fault() {
    block_on(async {
        let sim = crate::Simulator::new(1, std::iter::empty(), PacketSimulatorOptions::default());
        let storage = &sim.replicas[0].partition_storage;
        let faults = sim.storage_faults(0);
        let path = Path::new("/staged");
        let mut file = storage.open(path, OpenMode::Create).await.unwrap();
        faults
            .fail_next(StorageOperation::Write, FaultMode::SilentTornWrite)
            .unwrap();
        let error = faults
            .fail_next(StorageOperation::FileSync, FaultMode::SilentTornWrite)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        let error = faults.fail_at(0, FaultMode::SilentTornWrite).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        file.sync().await.unwrap();
        file.write(0, b"abcd".to_vec()).await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(storage.file_bytes(path).unwrap(), b"ab");
    });
}

#[test]
fn given_an_immediate_cut_when_lifecycle_retires_a_copy_should_only_bypass_the_driver() {
    block_on(async {
        let storage = storage_for_partition().await;
        storage.cut_after(0, Crash::PowerLoss);
        let directory = Path::new(DIRECTORY);
        let mut read = Box::pin(storage.exists(directory));
        assert!(poll!(&mut read).is_pending());
        let driver = storage.for_lifecycle();
        driver.remove_tree(directory).await.unwrap();
        assert!(!driver.exists(directory).await.unwrap());
        assert!(poll!(&mut read).is_pending());
        assert_eq!(storage.pending_crash(), Some(Crash::PowerLoss));
    });
}
