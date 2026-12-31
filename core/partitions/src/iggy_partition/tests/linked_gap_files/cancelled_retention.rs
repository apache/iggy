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

use super::super::eviction::tiered_partition_on_disk;
use super::*;
use crate::IggyPartitions;
use futures::channel::oneshot;
use server_common::sharding::ShardId;
use std::sync::mpsc;

struct HeldRetention {
    config: PartitionsConfig,
    partition: IggyPartition<IggyMessageBus>,
    log: String,
    release: mpsc::Sender<()>,
    finished: oneshot::Receiver<()>,
}

async fn cancel_retention(root: &Path) -> HeldRetention {
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root)).await;
    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(0, 2), origin_batch(40, 2)],
    ))
    .await;
    partition.io_notifier.borrow_mut().take();
    let log = config.get_messages_path(1, 1, 0, 0);
    let (started, release, finished) = crate::io::test_file_op::hold(log.clone(), 0);
    let mut retire = Box::pin(partition.remove_sealed_segments_up_to(1));
    assert!(matches!(
        futures::future::select(started, retire.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(retire);
    HeldRetention {
        config,
        partition,
        log,
        release,
        finished,
    }
}

#[compio::test]
async fn given_cancelled_retention_when_unmounted_should_drain_before_path_reuse() {
    let root = tempfile::tempdir().unwrap();
    let HeldRetention {
        partition,
        log,
        release,
        finished,
        ..
    } = Box::pin(cancel_retention(root.path())).await;
    let teardown = partition.capture_teardown();
    assert!(!partition.shutdown_io_complete());
    drop(partition);
    let mut drain = Box::pin(teardown.clone().drain());
    assert!(futures::poll!(drain.as_mut()).is_pending());
    drop(drain);
    let mut drain = Box::pin(teardown.drain());
    assert!(futures::poll!(drain.as_mut()).is_pending());
    assert!(Path::new(&log).is_file());
    release.send(()).unwrap();
    drain.await.unwrap();
    finished.await.unwrap();
    assert!(!Path::new(&log).exists());
}

#[compio::test]
async fn given_cancelled_retention_when_shutting_down_should_accept_the_unlink_once() {
    let root = tempfile::tempdir().unwrap();
    let HeldRetention {
        config,
        mut partition,
        release,
        finished,
        ..
    } = Box::pin(cancel_retention(root.path())).await;
    partition.begin_shutdown_io();
    release.send(()).unwrap();
    finished.await.unwrap();
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert!(partition.shutdown_io_complete());
    assert!(partition.writers_idle());
    assert_eq!(partition.stats.messages_count_inconsistent(), 2);
    assert_eq!(partition.stats.segments_count_inconsistent(), 1);
}

#[compio::test]
async fn given_cancelled_retention_when_mounted_should_wake_the_lane_after_unlink() {
    let root = tempfile::tempdir().unwrap();
    let HeldRetention {
        config,
        partition,
        log,
        release,
        finished,
    } = Box::pin(cancel_retention(root.path())).await;
    let (notified, mut wake) = futures::channel::mpsc::unbounded();
    let namespace = partition.namespace();
    let partitions = IggyPartitions::new(ShardId::new(0), config);
    partitions.set_io_notifier(
        Rc::new(move |_, _| notified.unbounded_send(()).unwrap()),
        crate::largest_legal_job_charge().unwrap(),
    );
    partitions.insert(namespace, partition);
    let partition = partitions.get_io_owner(&namespace).unwrap();
    wake.try_recv().unwrap();
    // A pump turn returns while the syscall is still held.
    assert!(matches!(
        Box::pin(partition.resume_io(partitions.config())).await,
        PartitionIoStep::Pending
    ));
    assert!(!partition.needs_io_retry());
    assert!(Path::new(&log).is_file());
    release.send(()).unwrap();
    finished.await.unwrap();
    futures::StreamExt::next(&mut wake).await.unwrap();
    Box::pin(settle_partition_io(partition, partitions.config())).await;
    assert!(partition.writers_idle());
    assert_eq!(partition.stats.messages_count_inconsistent(), 2);
    assert!(!Path::new(&log).exists());
}

#[compio::test]
async fn given_a_cancelled_inline_retention_log_unlink_when_install_reuses_its_name_should_wait() {
    Box::pin(reinstall_after_held_unlink(HeldUnlinkPhase::RetentionLog)).await;
}

#[compio::test]
async fn given_a_cancelled_inline_sidecar_unlink_when_install_reuses_its_name_should_wait() {
    Box::pin(reinstall_after_held_unlink(
        HeldUnlinkPhase::RetentionSidecarRetry,
    ))
    .await;
}

#[compio::test]
async fn given_a_cancelled_inline_trim_settlement_when_install_reuses_its_name_should_wait() {
    Box::pin(reinstall_after_held_unlink(HeldUnlinkPhase::RetentionTrim)).await;
}

#[compio::test]
async fn given_retirement_during_a_trim_retry_when_rotating_should_refuse_to_plant_the_segment() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    partition.io_notifier.borrow_mut().take();
    drop(partition.capture_segment_removal().unwrap());
    assert!(partition.retention_trim_pending());
    assert!(!partition.inline_retention_io_pending());

    let next_start = partition.log.active_segment().end_offset + 1;
    let next_log = config.get_messages_path(1, 1, 0, next_start);
    let teardown = partition.teardown_handle();
    let log = config.get_messages_path(1, 1, 0, 0);
    let (started, release, finished) = crate::io::test_file_op::hold(log, 0);
    let mut rotate = Box::pin(partition.rotate_segment(&config));
    assert!(matches!(
        futures::future::select(started, rotate.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    teardown.retire();
    release.send(()).unwrap();
    assert!(matches!(rotate.await, Err(IggyError::TransientNotAccepted)));
    finished.await.unwrap();
    assert!(partition.retention_trim_pending());
    assert!(!Path::new(&next_log).exists());
}

async fn assert_fenced_install(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    offer: &crate::state_transfer::PartitionStateTransferOffer,
) {
    let bytes = offered_segment_bytes(offer);
    let staged = Box::pin(stage_held_unlink_offer(receiver, offer, &bytes)).await;
    let chain = offer.chain.as_ref().map(|chain| chain.1.as_slice());
    let queued = receiver.queue_state_transfer_install_with_chain(
        offer.commit_op,
        staged.clone(),
        &offer.offsets.1,
        chain,
        0,
    );
    assert!(matches!(queued, Err(PartitionInstallError::SwapIo { .. })));
    let inline = Box::pin(receiver.install_state_transfer_with_chain(
        config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        chain,
    ))
    .await;
    assert!(matches!(inline, Err(PartitionInstallError::SwapIo { .. })));
    assert!(receiver.fatal().is_some());
}

#[compio::test]
async fn given_a_failed_chain_trim_when_installing_should_preserve_a_fenced_history() {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(linked_primary_on_disk(origin_root.path())).await;
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    Box::pin(origin.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut origin, &origin_config)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments[0].entry.frontier, 40);

    for accept_failure in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
        Box::pin(receiver.open_segment_chain(super::segment_chain::PREFIX))
            .await
            .unwrap();
        Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
        let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
        let chain = crate::segment_chain::chain_path(&directory);
        let saved_chain = root.path().join("saved-chain");
        std::fs::rename(&chain, &saved_chain).unwrap();
        std::fs::create_dir(&chain).unwrap();
        let log = config.get_messages_path(1, 1, 0, 0);
        let original = std::fs::read(&log).unwrap();
        let job = receiver.capture_segment_removal().unwrap();
        let result = job.execute(&receiver.storage()).await;
        assert!(matches!(result, crate::io::RetentionIoResult::TrimFailed));
        std::fs::remove_dir(&chain).unwrap();
        std::fs::rename(saved_chain, &chain).unwrap();

        if accept_failure {
            assert!(receiver.accept_segment_removal(result).is_err());
            assert!(receiver.fatal().is_some());
            Box::pin(assert_fenced_install(&mut receiver, &config, &offer)).await;
            assert!(receiver.capture_segment_removal().is_none());
            assert!(receiver.retention_trim_pending());
            assert_eq!(std::fs::read(&log).unwrap(), original);
            drop(receiver);
            assert_eq!(
                Box::pin(recovered_bounds(&config)).await,
                [(0, 2), (40, 41)]
            );
        } else {
            // Losing the completion leaves the cleanup pending, with no failure accepted.
            assert!(receiver.retention_trim_pending());
            assert!(receiver.fatal().is_none());
            Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
            assert_eq!(segment_bounds(&receiver), [(40, 41, false)]);
            assert_eq!(receiver.pending_retention_start(), None);
            assert!(!Path::new(&log).exists());
            // A later flush fault at the same commit also closes both install entries.
            receiver.fence_flush_failure();
            Box::pin(assert_fenced_install(&mut receiver, &config, &offer)).await;
            drop(receiver);
            assert_eq!(Box::pin(recovered_bounds(&config)).await, [(40, 41)]);
        }
    }
}

#[compio::test]
async fn given_an_install_queued_behind_a_failing_trim_should_refuse_before_swap() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    set_offset_dirs_under(&mut receiver, Path::new(&directory));
    let offer = Box::pin(serve_offer(&mut receiver)).await;
    let bytes = offered_segment_bytes(&offer);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &offer, &bytes)).await;
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();

    Box::pin(receiver.remove_sealed_segments_up_to(1)).await;
    let PartitionIoStep::Ready(plan) = Box::pin(receiver.resume_io(&config)).await else {
        panic!("expected the retention job");
    };
    let captured = receiver.capture_io(plan, &config).unwrap().unwrap();
    receiver
        .queue_state_transfer_install_with_chain(
            offer.commit_op,
            staged,
            &offer.offsets.1,
            offer.chain.as_ref().map(|chain| chain.1.as_slice()),
            0,
        )
        .unwrap();

    let chain = crate::segment_chain::chain_path(&directory);
    let saved = root.path().join("saved-chain");
    std::fs::rename(&chain, &saved).unwrap();
    let result = Box::pin(captured.job.execute()).await;
    assert!(matches!(
        result,
        crate::PartitionIoResult::Retention(crate::io::RetentionIoResult::TrimFailed)
    ));
    std::fs::rename(saved, chain).unwrap();
    assert!(receiver.accept_io(captured.identity, result).is_err());

    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        matches!(outcome, Err(PartitionInstallError::SwapIo { .. })),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_some());
    assert!(receiver.retention_trim_pending());
    assert_eq!(std::fs::read(log).unwrap(), original);
}
