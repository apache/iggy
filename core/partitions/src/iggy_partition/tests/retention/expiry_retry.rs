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
use crate::io::test_file_op;
use crate::segment_chain::{ChainError, chain_path};
use futures::future::{Either, select};

async fn queue_expiry(partition: &mut IggyPartition<IggyMessageBus>) {
    let _removed = partition
        .clean_expired_segments(IggyTimestamp::now(), one_second(), None)
        .await;
}

async fn capture(
    partition: &mut IggyPartition<IggyMessageBus>,
    wanted: PartitionIoContinuation,
) -> CapturedPartitionIo<PingPongSuperblock> {
    let config = repair_config();
    let PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("expected {wanted:?}");
    };
    assert_eq!(plan.continuation, wanted);
    partition.capture_io(plan, &config).unwrap().unwrap()
}

async fn fail_job(partition: &mut IggyPartition<IggyMessageBus>, path: &Path, skip: usize) {
    let job = Box::pin(capture(partition, PartitionIoContinuation::Retention)).await;
    let (started, release, finished) = test_file_op::hold(path.to_str().unwrap().into(), skip);
    test_file_op::fail_held(io::ErrorKind::PermissionDenied);
    let unblock = async {
        started.await.unwrap();
        release.send(()).unwrap();
        finished.await.unwrap();
    };
    let ((), outcome) = futures::join!(unblock, Box::pin(job.job.execute()));
    partition.accept_io(job.identity, outcome).unwrap();
    assert!(partition.fatal().is_none());
    assert!(!partition.serves_state_transfer());
    assert_eq!(partition.stats.messages_count_inconsistent(), 20);
    assert_eq!(partition.migration_start_offset(), 0);
    assert!(!partition.needs_io_retry());
}

#[compio::test]
async fn given_an_unlink_denial_when_retrying_should_require_the_pinned_log_and_exact_proof() {
    enum Change {
        Same,
        Replaced,
        Missing,
        Short,
        LostProof,
        ForeignProof,
        WiderProof,
    }
    for change in [
        Change::Same,
        Change::Replaced,
        Change::Missing,
        Change::Short,
        Change::LostProof,
        Change::ForeignProof,
        Change::WiderProof,
    ] {
        let (root, mut partition) = Box::pin(expiry_partition()).await;
        let dir = root.path().to_str().unwrap();
        let log = root.path().join("00000000000000000000.log");
        let body = fs::read(&log).unwrap();
        let index = log.with_extension("index");
        let proof = prefix(&partition, 9);
        Box::pin(queue_expiry(&mut partition)).await;
        Box::pin(fail_job(&mut partition, &log, 0)).await;
        assert_eq!(LocalExpiry::read(dir).await.unwrap(), Some(proof));
        assert_eq!(fs::read(&log).unwrap(), body);
        match change {
            Change::Same => {
                advance_cleanup_clock(&partition);
                Box::pin(fail_job(&mut partition, &log, 0)).await;
            }
            Change::Replaced => {
                fs::remove_file(&log).unwrap();
                fs::write(&log, &body).unwrap();
            }
            Change::Missing => fs::remove_file(&log).unwrap(),
            Change::Short => fs::write(&log, &body[..1]).unwrap(),
            Change::LostProof => fs::remove_file(root.path().join(LOCAL_EXPIRY_FILE)).unwrap(),
            Change::ForeignProof => LocalExpiry {
                incarnation: proof.incarnation + 1,
                ..proof
            }
            .replace(dir)
            .await
            .unwrap(),
            Change::WiderProof => LocalExpiry {
                through: 19,
                ..proof
            }
            .replace(dir)
            .await
            .unwrap(),
        }
        advance_cleanup_clock(&partition);
        let retry = Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await;
        let result = partition.accept_io(retry.identity, Box::pin(retry.job.execute()).await);
        if matches!(change, Change::Same) {
            result.unwrap();
            assert_eq!(partition.migration_start_offset(), 10);
            assert_eq!(partition.stats.messages_count_inconsistent(), 10);
            assert!(!index.exists() && !log.exists());
        } else {
            assert_eq!(result, Err(IggyError::CannotReadFile));
            assert!(partition.fatal().is_some());
            assert_eq!(partition.migration_start_offset(), 0);
            assert_eq!(partition.stats.messages_count_inconsistent(), 20);
            assert!(index.exists());
            if matches!(
                change,
                Change::Replaced | Change::LostProof | Change::ForeignProof | Change::WiderProof
            ) {
                assert_eq!(fs::read(log).unwrap(), body);
            }
        }
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_temporarily_unreadable_expiry_when_retrying_should_keep_the_cleanup_stage() {
    for suffix in ["log", "index"] {
        let (root, mut partition) = Box::pin(expiry_partition()).await;
        let log = root.path().join("00000000000000000000.log");
        Box::pin(queue_expiry(&mut partition)).await;
        Box::pin(fail_job(&mut partition, &log.with_extension(suffix), 0)).await;

        // Make the same directory temporarily untraversable, including for
        // privileged test runners. The marker and segment files stay intact.
        let holder = tempfile::tempdir_in(root.path().parent().unwrap()).unwrap();
        let hidden = holder.path().join("partition");
        fs::rename(root.path(), &hidden).unwrap();
        fs::write(root.path(), []).unwrap();
        advance_cleanup_clock(&partition);
        let retry = Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await;
        let result = Box::pin(retry.job.execute()).await;
        fs::remove_file(root.path()).unwrap();
        fs::rename(&hidden, root.path()).unwrap();

        partition.accept_io(retry.identity, result).unwrap();
        assert!(partition.fatal().is_none());
        assert_eq!(partition.migration_start_offset(), 0);
        assert_eq!(partition.stats.messages_count_inconsistent(), 20);
        assert!(!partition.serves_state_transfer());
        assert_eq!(log.exists(), suffix == "log");
        assert!(log.with_extension("index").is_file());

        advance_cleanup_clock(&partition);
        let retry = Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await;
        partition
            .accept_io(retry.identity, Box::pin(retry.job.execute()).await)
            .unwrap();
        assert_eq!(partition.migration_start_offset(), 10);
        assert_eq!(partition.stats.messages_count_inconsistent(), 10);
        assert!(!log.exists() && !log.with_extension("index").exists());
    }
}

#[compio::test]
async fn given_a_failed_marker_barrier_when_the_log_is_replaced_should_preserve_the_replacement() {
    let (root, mut partition) = Box::pin(expiry_partition()).await;
    let log = root.path().join("00000000000000000000.log");
    let body = fs::read(&log).unwrap();
    Box::pin(queue_expiry(&mut partition)).await;
    Box::pin(fail_job(&mut partition, root.path(), 0)).await;
    assert_eq!(
        LocalExpiry::read(root.path().to_str().unwrap())
            .await
            .unwrap(),
        Some(prefix(&partition, 9))
    );
    fs::remove_file(&log).unwrap();
    fs::write(&log, &body).unwrap();
    advance_cleanup_clock(&partition);
    let retry = Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await;
    assert!(
        partition
            .accept_io(retry.identity, Box::pin(retry.job.execute()).await)
            .is_err()
    );
    assert!(partition.fatal().is_some());
    assert_eq!(fs::read(&log).unwrap(), body);
    assert!(log.with_extension("index").exists());
}

#[compio::test]
async fn given_a_cancelled_expiry_when_tiering_preempts_should_open_only_after_durable_cleanup() {
    for (suffix, skip) in [
        ("log", 0),
        ("index", 0),
        (crate::segment_anchor::ANCHOR_EXTENSION, 0),
        ("directory", 1),
    ] {
        let (root, mut partition) = Box::pin(expiry_partition()).await;
        partition.io_notifier.borrow_mut().take();
        let dir = root.path().to_str().unwrap();
        let log = root.path().join("00000000000000000000.log");
        let blocked = if suffix == "directory" {
            root.path().to_owned()
        } else {
            log.with_extension(suffix)
        };
        let (started, release, finished) =
            test_file_op::hold(blocked.to_str().unwrap().into(), skip);
        test_file_op::fail_held(io::ErrorKind::PermissionDenied);
        let mut cleaner = Box::pin(queue_expiry(&mut partition));
        assert!(matches!(
            select(started, cleaner.as_mut()).await,
            Either::Left((Ok(()), _))
        ));
        drop(cleaner);
        let prefix = crate::object_prefix(partition.namespace(), partition.created_revision());
        partition.enable_tiering(prefix);
        assert!(!partition.is_tiered());
        assert!(partition.read_history_is_changing());
        assert!(
            matches!(partition.open_segment_chain(prefix).await, Err(ChainError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock)
        );
        release.send(()).unwrap();
        finished.await.unwrap();
        assert!(matches!(
            Box::pin(partition.resume_io(&repair_config())).await,
            PartitionIoStep::Progress
        ));
        partition.set_io_notifier(
            Rc::new(|_, _| {}),
            crate::largest_legal_job_charge().unwrap(),
        );
        assert_eq!(log.exists(), suffix == "log");
        assert_eq!(
            log.with_extension("index").exists(),
            matches!(suffix, "log" | "index")
        );
        assert!(!Path::new(&chain_path(dir)).exists());
        for _ in 0..2 {
            Box::pin(queue_expiry(&mut partition)).await;
            partition.enable_tiering(prefix);
            assert_eq!(partition.pending_tiering(), Some(prefix));
            assert!(matches!(
                Box::pin(partition.resume_io(&repair_config())).await,
                PartitionIoStep::Pending
            ));
            assert!(!partition.needs_io_retry());
        }
        advance_cleanup_clock(&partition);
        assert!(partition.needs_io_retry());
        let retry = Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await;
        partition
            .accept_io(retry.identity, Box::pin(retry.job.execute()).await)
            .unwrap();
        assert!(!partition.is_tiered());
        assert_eq!(partition.migration_start_offset(), 10);
        let open = Box::pin(capture(&mut partition, PartitionIoContinuation::Tiering)).await;
        // Local cleaner requests even after the open is submitted cannot expire a second front.
        Box::pin(queue_expiry(&mut partition)).await;
        let opened = Box::pin(open.job.execute()).await;
        assert!(!partition.is_tiered());
        assert!(matches!(
            Box::pin(partition.resume_io(&repair_config())).await,
            PartitionIoStep::Pending
        ));
        partition.accept_io(open.identity, opened).unwrap();
        Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
        assert_eq!(partition.object_prefix(), Some(prefix));
        assert_eq!(partition.pending_tiering(), None);
        assert_eq!(partition.chain_trim_point(), Some(9));
        assert_eq!(partition.stats.messages_count_inconsistent(), 10);
        assert!(partition.fatal().is_none());
    }
}

#[compio::test]
async fn given_an_open_in_flight_when_truncation_commits_should_honor_its_watermark() {
    let (root, mut partition) = Box::pin(expiry_partition()).await;
    let prefix = crate::object_prefix(partition.namespace(), partition.created_revision());
    partition.enable_tiering(prefix);
    let open = Box::pin(capture(&mut partition, PartitionIoContinuation::Tiering)).await;
    let _queued = partition.remove_sealed_segments_up_to(9).await;
    Box::pin(queue_expiry(&mut partition)).await;
    partition
        .accept_io(open.identity, Box::pin(open.job.execute()).await)
        .unwrap();
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert_eq!(partition.chain_trim_point(), Some(9));
    assert_eq!(partition.migration_start_offset(), 10);
    assert!(root.path().join("00000000000000000010.log").exists());
    assert!(partition.fatal().is_none());
}

#[compio::test]
async fn given_queued_local_expiry_when_opening_the_chain_should_only_honor_committed_truncation() {
    for committed in [None, Some(9)] {
        let (root, mut partition) = Box::pin(expiry_partition()).await;
        Box::pin(queue_expiry(&mut partition)).await;
        if let Some(through) = committed {
            let _queued = partition.remove_sealed_segments_up_to(through).await;
        }
        let prefix = crate::object_prefix(partition.namespace(), partition.created_revision());
        partition.open_segment_chain(prefix).await.unwrap();
        Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
        assert_eq!(partition.chain_trim_point(), committed);
        assert_eq!(
            partition.migration_start_offset(),
            committed.map_or(0, |last| last + 1)
        );
        assert_eq!(
            root.path().join("00000000000000000000.log").exists(),
            committed.is_none()
        );
        assert!(root.path().join("00000000000000000010.log").is_file());
    }
}

#[compio::test]
async fn given_a_pending_chain_open_when_inline_truncation_yields_should_keep_its_watermark() {
    let (root, mut partition) = Box::pin(expiry_partition()).await;
    partition.io_notifier.borrow_mut().take();
    let prefix = crate::object_prefix(partition.namespace(), partition.created_revision());
    partition.enable_tiering(prefix);
    let removal = partition.remove_sealed_segments_up_to(9).await;
    assert_eq!(removal.segments, 0);
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert_eq!(partition.chain_trim_point(), Some(9));
    assert_eq!(partition.migration_start_offset(), 10);
    assert!(!root.path().join("00000000000000000000.log").exists());
    assert!(root.path().join("00000000000000000010.log").is_file());
}

#[compio::test]
async fn given_failed_expiry_preparation_when_a_truncation_waits_for_open_should_keep_the_watermark()
 {
    use futures::FutureExt;

    for inline in [false, true] {
        let (root, mut partition) = Box::pin(expiry_partition()).await;
        let blocked = root
            .path()
            .join(format!("{LOCAL_EXPIRY_FILE}{STAGING_SUFFIX}"));
        fs::create_dir(&blocked).unwrap();
        let old_job = if inline {
            partition.io_notifier.borrow_mut().take();
            let mut cleanup = std::pin::pin!(queue_expiry(&mut partition));
            assert!(cleanup.as_mut().now_or_never().is_none());
            None
        } else {
            Box::pin(queue_expiry(&mut partition)).await;
            Some(Box::pin(capture(&mut partition, PartitionIoContinuation::Retention)).await)
        };
        assert!(partition.local_expiry_pending());
        let prefix = crate::object_prefix(partition.namespace(), partition.created_revision());
        partition.enable_tiering(prefix);
        let removal = Box::pin(partition.remove_sealed_segments_up_to(9)).await;
        assert_eq!(removal.segments, 0);
        if let Some(old) = old_job {
            let result = Box::pin(old.job.execute()).await;
            assert!(matches!(
                result,
                PartitionIoResult::Retention(RetentionIoResult::ExpiryFailed(_))
            ));
            assert!(partition.accept_io(old.identity, result).is_err());
        }
        assert!(partition.fatal().is_none());
        assert!(!root.path().join(LOCAL_EXPIRY_FILE).exists());
        fs::remove_dir(blocked).unwrap();

        Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
        assert_eq!(partition.chain_trim_point(), Some(9));
        assert_eq!(partition.migration_start_offset(), 10);
        assert!(!root.path().join("00000000000000000000.log").exists());
        assert!(root.path().join("00000000000000000010.log").is_file());
    }
}
