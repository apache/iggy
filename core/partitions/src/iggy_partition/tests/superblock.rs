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
use consensus::{GroupConfiguration, ReplicaSet, VsrAction};
use iggy_binary_protocol::PrepareHeader;
use server_common::sharding::IggyNamespace;
use std::rc::Rc;

#[compio::test]
async fn certified_empty_wal_without_superblock_preserves_its_log_view() {
    const CREATED_VIEW: u32 = 2;
    const LOG_VIEW: u32 = 5;
    let directory = tempfile::tempdir().unwrap();
    let mut partition = partition_at_view(CREATED_VIEW, 0);
    partition.set_partition_dir(directory.path().to_string_lossy().into_owned());
    partition.runtime_options.durability = iggy_common::Durability::Persisted;
    let wal = directory.path().join("prepares-0");
    let mut journal =
        journal::PartitionPrepareJournal::open(&wal, partition.consensus().group(), 0)
            .await
            .unwrap();
    journal.certify_log_view(LOG_VIEW, 0, 0).await.unwrap();
    drop(journal);

    partition.open_persistence().await.unwrap();

    assert_eq!(partition.consensus().view(), LOG_VIEW);
    assert_eq!(partition.consensus().log_view(), LOG_VIEW);
    assert!(!partition.requires_state_transfer());
    drop(partition);
    let journal =
        journal::PartitionPrepareJournal::open(&wal, IggyNamespace::new(1, 1, 0).inner(), 0)
            .await
            .unwrap();
    assert_eq!(journal.certified_log_view(), Some(LOG_VIEW));
}

#[compio::test]
async fn pending_wal_acks_wait_for_the_superblock_prepass() {
    let directory = tempfile::tempdir().unwrap();
    let mut partition = partition_at_view(3, 3);
    partition.set_partition_dir(directory.path().to_string_lossy().into_owned());
    partition.runtime_options.durability = iggy_common::Durability::Persisted;
    partition.open_persistence().await.unwrap();
    let prepare = checksummed_segment_prepare(1, 0, 0, b"pending").transmute_header(
        |mut original, header: &mut PrepareHeader| {
            original.view = 3;
            original.checksum = original.identity_checksum();
            *header = original;
        },
    );
    let header = *prepare.header();
    partition.consensus().sequencer().set_sequence(header.op);
    partition
        .consensus()
        .set_last_prepare_checksum(header.checksum);
    partition
        .log
        .journal()
        .inner
        .append(prepare.clone().into_frozen())
        .await
        .unwrap();
    let persistence = partition.persistence.as_ref().unwrap();
    persistence.append(prepare.into_frozen(), true).unwrap();
    assert!(!partition.register_rebuilt_ack(&header));
    persistence.certify_log_view(3, header.op, header.checksum);
    partition.start_persistence();
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    let store = Rc::new(RecordingSuperblock::default());
    partition.set_superblock(store.clone(), None);
    assert!(partition.consensus().needs_superblock_persist());

    partition.drive_persistence().await;

    assert_eq!(
        store.attempts.get(),
        0,
        "the serial ACK drain must not issue a superblock write"
    );
    assert!(
        partition
            .pending_persisted_acks
            .borrow()
            .contains_key(&header.op)
    );
    assert!(partition.persist_superblock_if_needed().await);
    partition.drive_persistence().await;
    assert_eq!(store.attempts.get(), 1);
    assert!(partition.pending_persisted_acks.borrow().is_empty());
}

#[compio::test]
async fn given_a_primary_whose_view_is_not_durable_when_a_client_sends_should_refuse_until_it_is() {
    let mut consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        IggyNamespace::new(1, 1, 0).inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.set_view(3);
    consensus.set_log_view(3);
    consensus.init();
    let partition: IggyPartition<_, RecordingSuperblock> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    );
    assert!(!partition.consensus().is_follower());
    assert!(partition.consensus().needs_superblock_persist());
    assert!(partition.refuses_requests());

    assert!(partition.persist_superblock_if_needed().await);

    assert!(!partition.refuses_requests());
}

#[compio::test]
async fn given_a_queued_request_when_the_view_is_not_durable_should_not_promote_until_it_is() {
    let consensus = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        IggyNamespace::new(1, 1, 0).inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition: IggyPartition<_, RecordingSuperblock> =
        IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(1024 * 1024),
        );
    let mut request = checksumless_send_request(partition.namespace(), 1);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(partition.namespace(), 0));
    let queued = consensus::RequestEntry::new(request);
    assert!(partition.consensus.push_queued_request(queued).is_ok());
    partition.consensus.set_view(3);
    partition.consensus.set_log_view(3);
    assert!(partition.consensus().is_primary() && partition.consensus().needs_superblock_persist());
    assert!(
        !partition.queued_requests_ready(),
        "the IO lane must not schedule a queue drain while the view is not durable"
    );

    partition.drain_request_queue_into_prepares(1).await;
    assert_eq!(
        partition.consensus().request_queue_len(),
        1,
        "a queued request must stay queued while the view is not durable"
    );

    assert!(partition.persist_superblock_if_needed().await);
    assert!(partition.queued_requests_ready());
    partition.drain_request_queue_into_prepares(1).await;
    assert_eq!(partition.consensus().request_queue_len(), 0);
}

#[compio::test]
async fn pending_prepare_ack_uses_topic_durability_after_superblock_completion() {
    for durability in [
        iggy_common::Durability::Replicated,
        iggy_common::Durability::Persisted,
    ] {
        for dispatched in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut partition = partition_at_view(0, 0);
            partition.set_partition_dir(directory.path().to_string_lossy().into_owned());
            partition.runtime_options.durability = durability;
            partition.open_persistence().await.unwrap();
            let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
            let prepare = checksummed_segment_prepare(1, 0, 0, b"pending");
            let header = *prepare.header();
            partition.consensus.sequencer().set_sequence(header.op);
            partition
                .consensus
                .set_last_prepare_checksum(header.checksum);
            partition
                .log
                .journal()
                .inner
                .append(prepare.clone().into_frozen())
                .await
                .unwrap();
            persistence.append(prepare.into_frozen(), false).unwrap();
            assert!(persistence.start());
            Rc::clone(&persistence).run().await;
            assert!(!persistence.is_durable(&header));
            partition.consensus.set_view(3);
            let store = Rc::new(RecordingSuperblock::default());
            partition.set_superblock(store, None);
            partition.set_io_notifier(
                Rc::new(|_, _| {}),
                crate::largest_legal_job_charge().unwrap(),
            );
            assert!(!partition.send_prepare_ok(&header).await);
            assert!(
                partition
                    .pending_persisted_acks
                    .borrow()
                    .contains_key(&header.op)
            );
            assert!(!partition.persist_superblock_if_needed().await);
            let config = repair_config();
            let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
                panic!("the superblock write must be ready");
            };
            assert_eq!(
                plan.continuation,
                crate::PartitionIoContinuation::Superblock
            );
            execute_partition_io_plan(&mut partition, &config, plan).await;
            assert!(!partition.consensus.needs_superblock_persist());
            assert!(!persistence.is_durable(&header));
            if dispatched {
                partition.resume_pending_prepare_ack().await;
            } else {
                partition.drive_persistence().await;
            }
            assert_eq!(
                partition
                    .pending_persisted_acks
                    .borrow()
                    .contains_key(&header.op),
                durability == iggy_common::Durability::Persisted,
                "{durability:?}, dispatched: {dispatched}"
            );
        }
    }
}

/// One superblock write per block, not per batch: a fence writing per append
/// would put two fsyncs in front of every produce.
#[compio::test]
async fn given_appends_inside_the_block_when_fencing_should_write_the_superblock_once() {
    let store = Rc::new(RecordingSuperblock::default());
    let mut partition = solo_recording_partition();
    partition.set_superblock(store.clone(), None);
    partition.set_offset_reservation_lease(test_lease(16));

    assert!(partition.reserve_offsets_through(0).await);
    assert_eq!(store.attempts.get(), 1, "the first offset claims a block");
    assert_eq!(
        last_recorded_reservation(&store),
        17,
        "the claim runs one past the offset plus the lease"
    );

    for offset in 1..=16 {
        assert!(partition.reserve_offsets_through(offset).await);
    }
    assert_eq!(
        store.attempts.get(),
        1,
        "every offset inside the block is covered by the claim already on disk"
    );

    assert!(partition.reserve_offsets_through(17).await);
    assert_eq!(
        store.attempts.get(),
        2,
        "the first offset past the block extends it"
    );
    assert_eq!(last_recorded_reservation(&store), 34);
}

#[compio::test]
async fn given_failing_superblock_when_fencing_should_refuse() {
    let store = Rc::new(RecordingSuperblock::default());
    let mut partition = solo_recording_partition();
    partition.set_superblock(store.clone(), None);
    partition.set_offset_reservation_lease(test_lease(4));
    store.fail_writes.set(true);

    assert!(
        !partition.reserve_offsets_through(0).await,
        "an unrecordable claim must refuse the append"
    );
}

#[compio::test]
async fn quarantine_finishes_after_a_failed_pending_or_running_superblock_write() {
    const STEPS_MAX: usize = 16;
    for running in [false, true] {
        let mut partition = partition_at_view(1, 1);
        let store = Rc::new(RecordingSuperblock::default());
        store.fail_writes.set(true);
        partition.set_superblock(Rc::clone(&store), None);
        partition.set_io_notifier(
            Rc::new(|_, _| {}),
            crate::largest_legal_job_charge().unwrap(),
        );
        assert!(!partition.persist_superblock_if_needed().await);
        let config = repair_config();
        let captured = if running {
            let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
                panic!("view persistence must be ready");
            };
            Some(partition.capture_io(plan, &config).unwrap().unwrap())
        } else {
            None
        };
        partition.begin_quarantine(partition.offset_frontier());
        if let Some(captured) = captured {
            let result = captured.job.execute().await;
            partition.accept_io(captured.identity, result).unwrap();
            captured.gate.unwrap().release();
        }
        // While writes fail, quarantine must stay in its frontier phase rather
        // than moving files with a stale frontier.
        for _ in 0..STEPS_MAX {
            match partition.resume_io(&config).await {
                crate::PartitionIoStep::Ready(plan) => {
                    execute_partition_io_plan(&mut partition, &config, plan).await;
                }
                crate::PartitionIoStep::QuarantineFinished(outcome) => {
                    panic!(
                        "quarantine must not finish before its frontier write succeeds: {outcome:?}"
                    );
                }
                crate::PartitionIoStep::Progress | crate::PartitionIoStep::Pending => {}
                crate::PartitionIoStep::WireActions(_)
                | crate::PartitionIoStep::Transition(_)
                | crate::PartitionIoStep::PrimaryTransfer(_)
                | crate::PartitionIoStep::ViewApplied { .. }
                | crate::PartitionIoStep::TransferReady
                | crate::PartitionIoStep::InstallFinished { .. } => {
                    panic!("unexpected quarantine continuation")
                }
            }
        }
        assert!(!partition.shutdown_io_complete());
        assert_eq!(store.attempts.get(), 1);

        // Once the disk recovers and backoff expires, quarantine persists the
        // lowered frontier and completes cleanly.
        store.fail_writes.set(false);
        partition.superblock_retry_after_micros.set(0);
        let mut finished = false;
        for _ in 0..STEPS_MAX {
            match partition.resume_io(&config).await {
                crate::PartitionIoStep::Ready(plan) => {
                    execute_partition_io_plan(&mut partition, &config, plan).await;
                }
                crate::PartitionIoStep::QuarantineFinished(outcome) => {
                    assert!(outcome.is_ok());
                    finished = true;
                    break;
                }
                crate::PartitionIoStep::Progress | crate::PartitionIoStep::Pending => {}
                crate::PartitionIoStep::WireActions(_)
                | crate::PartitionIoStep::Transition(_)
                | crate::PartitionIoStep::PrimaryTransfer(_)
                | crate::PartitionIoStep::ViewApplied { .. }
                | crate::PartitionIoStep::TransferReady
                | crate::PartitionIoStep::InstallFinished { .. } => {
                    panic!("unexpected quarantine continuation")
                }
            }
        }
        assert!(finished);
        assert_eq!(store.attempts.get(), 2);
        assert!(partition.shutdown_io_complete());
    }
}

#[compio::test]
async fn given_failing_superblock_when_persist_gate_runs_should_withhold_and_back_off() {
    for (view, log_view) in [(1, 1), (2, 0)] {
        let case = format!("view {view}, log_view {log_view}");
        let mut partition = partition_at_view(view, log_view);
        let store = Rc::new(RecordingSuperblock::default());
        store.fail_writes.set(true);
        partition.set_superblock(store.clone(), None);

        assert!(
            !partition.persist_superblock_if_needed().await,
            "{case}: a failed write must withhold the send"
        );
        assert_eq!(store.attempts.get(), 1, "{case}");
        assert!(
            !partition.persist_superblock_if_needed().await,
            "{case}: the backoff window must withhold without retrying the write"
        );
        assert_eq!(store.attempts.get(), 1, "{case}");
        assert!(
            partition.consensus().needs_superblock_persist(),
            "{case}: the view stays undurable until a write lands"
        );
        assert!(
            partition.view_persist_pending(),
            "{case}: the view waits for the retry of its write"
        );
    }
}

#[compio::test]
async fn given_an_undurable_view_when_its_superblock_write_passes_the_lane_should_wait_until_it_lands()
 {
    let mut partition = partition_at_view(1, 1);
    partition.set_superblock(Rc::new(RecordingSuperblock::default()), None);
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    assert!(partition.consensus().needs_superblock_persist());
    assert!(
        !partition.view_persist_pending(),
        "a view that no write was asked for does not wait for local I/O"
    );

    assert!(!partition.persist_superblock_if_needed().await);
    assert!(partition.view_persist_pending(), "the write is queued");
    let config = repair_config();
    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("view persistence must be ready");
    };
    let captured = partition.capture_io(plan, &config).unwrap().unwrap();
    assert!(partition.view_persist_pending(), "the write runs");

    let result = captured.job.execute().await;
    partition.accept_io(captured.identity, result).unwrap();
    captured.gate.unwrap().release();
    assert!(!partition.view_persist_pending(), "the write landed");
    assert!(partition.persist_superblock_if_needed().await);
}

#[compio::test]
async fn given_a_reused_view_when_releasing_wire_actions_should_send_only_current_actions() {
    const VIEW: u32 = 5;
    let target = target_configuration();
    for queue_probe in [false, true] {
        let mut partition = test_partition_on_shared_bus(3);
        partition.consensus_mut().set_view(VIEW);
        partition.consensus().set_log_view(VIEW);
        partition.set_io_notifier(
            Rc::new(|_, _| {}),
            crate::largest_legal_job_charge().unwrap(),
        );
        let group = partition.consensus().group();
        partition.defer_wire_actions(vec![VsrAction::SendStartViewChange { view: VIEW, group }]);
        partition
            .consensus()
            .enter_configuration_in_place(target, VIEW)
            .unwrap();
        if queue_probe {
            partition
                .defer_wire_actions(vec![VsrAction::SendRequestStartView { view: VIEW, group }]);
        }

        let step = partition.resume_io(&repair_config()).await;
        if queue_probe {
            let crate::PartitionIoStep::WireActions(actions) = step else {
                panic!("the target probe must be released");
            };
            assert!(matches!(
                actions.as_slice(),
                [VsrAction::SendRequestStartView { .. }]
            ));
        } else {
            assert!(!matches!(step, crate::PartitionIoStep::WireActions(_)));
        }
    }
}

#[compio::test]
async fn given_a_source_superblock_write_when_entering_a_late_view_should_persist_the_target_epoch()
{
    let mut group = VsrConsensus::new(
        TEST_CLUSTER,
        0,
        3,
        IggyNamespace::new(1, 1, 0).inner(),
        Rc::new(IggyMessageBus::new(0)),
        LocalPipeline::new(),
    );
    group.set_view(8);
    group.set_log_view(8);
    group.init_as_backup();
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        group,
        IggyByteSize::from(1024 * 1024),
    );
    let store = Rc::new(RecordingSuperblock::default());
    partition.set_superblock(Rc::clone(&store), None);
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    assert!(!partition.persist_superblock_if_needed().await);
    let config = repair_config();
    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("expected source superblock write");
    };
    let captured = partition.capture_io(plan, &config).unwrap().unwrap();
    let target = target_configuration();
    partition
        .consensus()
        .enter_configuration_in_place(target, 5)
        .unwrap();
    let result = captured.job.execute().await;
    partition.accept_io(captured.identity, result).unwrap();
    captured.gate.unwrap().release();
    assert!(partition.consensus().needs_superblock_persist());
    assert!(!partition.persist_superblock_if_needed().await);
    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("expected target superblock write");
    };
    execute_partition_io_plan(&mut partition, &config, plan).await;
    assert!(partition.persist_superblock_if_needed().await);
    let writes = store.writes.borrow();
    assert_eq!(writes.len(), 2);
    let written = consensus::VsrState::try_from(writes[1].as_slice()).unwrap();
    assert_eq!(written.configuration.unwrap().configuration, target);
    // The target's first view is fixed by the cut. The earlier, higher
    // source view belongs to a different configuration epoch.
    assert_eq!((written.view, written.log_view), (5, 5));
}

fn target_configuration() -> GroupConfiguration {
    GroupConfiguration::new(
        1.into(),
        ReplicaSet::new(&[0, 1, 3]).unwrap(),
        &[1_u128.into(), 2_u128.into(), 4_u128.into()],
    )
    .unwrap()
}
