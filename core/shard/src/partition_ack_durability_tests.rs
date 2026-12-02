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

use consensus::LocalPipeline;

use consensus::PlaneKind;
use iggy_binary_protocol::ConsensusHeader;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::PrepareOkHeader;
use iggy_binary_protocol::RequestStartViewHeader;
use iggy_binary_protocol::StartViewHeader;

use iggy_common::PartitionStats;
use iggy_common::{Durability, IggyByteSize, TopicRuntimeOptions};
use journal::prepare_journal::PrepareJournal;
use message_bus::IggyMessageBus;
use server_common::iobuf::Owned;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[compio::test]
#[allow(clippy::too_many_lines)]
async fn ordinary_start_view_replies_do_not_turn_missing_bodies_into_canonical_headers() {
    let bus = IggyMessageBus::new(0);
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = sent.clone();
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    for replica in 1..3 {
        crate::test_support::connect_replica_on(&bus, replica, 1);
    }
    let consensus = VsrConsensus::new(1, 0, 3, 42, bus, LocalPipeline::new());
    consensus.init();
    let partition: Box<IggyPartition<IggyMessageBus>> =
        Box::new(IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(1024 * 1024),
        ));
    let mut headers: Vec<PrepareHeader> = Vec::new();
    for op in 1..=2 {
        let prepare = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::StoreConsumerOffset;
                header.cluster = 1;
                header.group = 42;
                header.op = op;
                header.parent = headers.last().map_or(0, |previous| previous.checksum);
                header.timestamp = op;
                header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
                header.checksum = header.identity_checksum();
            },
        );
        headers.push(*prepare.header());
        partition
            .log
            .journal()
            .inner
            .append(prepare.into_frozen())
            .await
            .unwrap();
    }
    let consensus = partition.consensus();
    consensus.sequencer().set_sequence(2);
    consensus.advance_commit_max(1);
    let probe = Message::<RequestStartViewHeader>::new(size_of::<RequestStartViewHeader>())
        .transmute_header(|_, header: &mut RequestStartViewHeader| {
            header.command = Command::RequestStartView;
            header.cluster = 1;
            header.replica = 1;
            header.group = 42;
            header.size = u32::try_from(size_of::<RequestStartViewHeader>()).unwrap();
            header.seal();
        });
    let actions = consensus.handle_request_start_view(PlaneKind::Partitions, probe.header());
    dispatch_partition_wire_actions::<_, _, PrepareJournal, _>(consensus, &partition, actions)
        .await;
    assert_eq!(
        sent.borrow().len(),
        1,
        "probe reply is addressed to its requester"
    );
    respond_start_view::<_, _, PrepareJournal>(consensus).await;
    assert_eq!(
        sent.borrow().len(),
        3,
        "stale-view correction reaches both backups"
    );
    let backup = Box::new(VsrConsensus::new(
        1,
        1,
        3,
        42,
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    ));
    backup.init();
    for frame in sent.borrow().iter() {
        let header_size = size_of::<StartViewHeader>();
        assert_eq!(frame.len(), header_size);
        let message =
            Message::<StartViewHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        backup.handle_start_view(
            PlaneKind::Partitions,
            message.header(),
            &message.as_slice()[header_size..],
        );
        assert!(!backup.view_log_is_pending());
        let suffix = build_dvc_suffix(
            backup.commit_max(),
            backup.sequencer().current_sequence(),
            |_| None,
            None,
            0..=0,
        );
        assert_eq!(
            suffix.nack_bitset(),
            1,
            "the uncommitted body is still missing"
        );
    }
    sent.borrow_mut().clear();
    headers.reverse();
    // A merge concludes a view change, so its StartView opens a newer view. View 3
    // is led by replica 0 again; another view-0 StartView at the backup's head is
    // a duplicate the backup ignores.
    dispatch_partition_wire_actions::<_, _, PrepareJournal, _>(
        consensus,
        &partition,
        vec![VsrAction::SendStartView {
            view: 3,
            op: 2,
            commit: 1,
            incarnation: 0,
            target: Some(1),
            group: 42,
            suffix: headers,
        }],
    )
    .await;
    let frames = sent.borrow();
    assert_eq!(frames.len(), 1);
    let header_size = size_of::<StartViewHeader>();
    let message =
        Message::<StartViewHeader>::try_from(Owned::copy_from_slice(frames[0].as_slice())).unwrap();
    consensus::dvc_suffix_decode(&message.as_slice()[header_size..], 2, 0, 0).unwrap();
    backup.handle_start_view(
        PlaneKind::Partitions,
        message.header(),
        &message.as_slice()[header_size..],
    );
    assert!(
        backup.view_log_is_pending(),
        "a merge-concluding suffix still reaches the backup"
    );
}

/// A primary with a consumer-offset WAL under `directory` whose journal
/// holds op 1 that the WAL has not taken yet.
#[allow(clippy::future_not_send)]
async fn primary_with_journaled_offset_prepare(
    directory: &std::path::Path,
    durability: Durability,
) -> IggyPartition<IggyMessageBus> {
    let consensus = VsrConsensus::new(1, 0, 3, 42, IggyMessageBus::new(0), LocalPipeline::new());
    consensus.init();
    consensus.mark_superblock_durable(0, 0);
    let mut partition: IggyPartition<IggyMessageBus> = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1024 * 1024),
    );
    partition.set_partition_dir(directory.to_string_lossy().into_owned());
    partition.set_runtime_options(TopicRuntimeOptions {
        consumer_offset_durability: durability,
        ..TopicRuntimeOptions::default()
    });
    partition.open_persistence().await.unwrap();
    let prepare = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::StoreConsumerOffset;
            header.cluster = 1;
            header.group = 42;
            header.op = 1;
            header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
            header.checksum = header.identity_checksum();
        },
    );
    partition
        .log
        .journal()
        .inner
        .append(prepare.into_frozen())
        .await
        .unwrap();
    partition.consensus().sequencer().set_sequence(1);
    partition
}

/// Drive the WAL writer until the loopback carries a self-ack, bounded.
#[allow(clippy::future_not_send)]
async fn await_self_acks(
    partition: &mut IggyPartition<IggyMessageBus>,
) -> Vec<Message<GenericHeader>> {
    let mut acknowledgments = Vec::new();
    for _ in 0..100 {
        compio::runtime::time::sleep(Duration::from_millis(10)).await;
        partition.drive_persistence().await;
        partition
            .consensus()
            .drain_loopback_into(&mut acknowledgments);
        if !acknowledgments.is_empty() {
            break;
        }
    }
    acknowledgments
}

#[compio::test]
async fn given_a_local_write_retry_when_dispatched_should_resubmit_the_prepare_and_ack_once_durable()
 {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let directory = std::env::temp_dir().join(format!(
        "iggy-retry-local-write-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir(&directory).unwrap();
    // Boxed: the setup future carries a whole partition, and holding it
    // inline next to the test's own copy overflows the test thread's stack.
    let mut partition = Box::pin(primary_with_journaled_offset_prepare(
        &directory,
        Durability::Persisted,
    ))
    .await;
    dispatch_partition_journal_actions(
        partition.consensus(),
        &partition,
        &[VsrAction::RetryLocalWrite { op: 1 }],
    )
    .await;
    let mut acknowledgments = await_self_acks(&mut partition).await;
    assert_eq!(
        acknowledgments.len(),
        1,
        "the retry must re-submit op 1 to the WAL and self-ack it once durable"
    );
    let ack: Message<PrepareOkHeader> = acknowledgments
        .pop()
        .expect("one self-ack")
        .try_into_typed()
        .expect("loopback holds PrepareOks");
    assert_eq!(ack.header().op, 1);
    drop(partition);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A new primary whose copy holds no history record counts no rebuilt
/// self-ack, or it could acknowledge before the record exists.
#[compio::test]
async fn given_a_copy_without_a_history_record_when_rebuilding_the_pipeline_should_add_no_self_ack()
{
    for recorded in [true, false] {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "iggy-rebuilt-self-ack-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        // Boxed: the setup future carries a whole partition, and holding it
        // inline next to the test's own copy overflows the test thread's stack.
        let mut partition = Box::pin(primary_with_journaled_offset_prepare(
            &directory,
            Durability::Persisted,
        ))
        .await;
        dispatch_partition_journal_actions(
            partition.consensus(),
            &partition,
            &[VsrAction::RetryLocalWrite { op: 1 }],
        )
        .await;
        assert_eq!(
            await_self_acks(&mut partition).await.len(),
            1,
            "op 1 is durable before the rebuild"
        );
        let consensus = partition.consensus();
        consensus.set_copy_history(consensus::CopyHistory::from_storage(recorded, false));
        dispatch_partition_journal_actions(
            consensus,
            &partition,
            &[VsrAction::RebuildPipeline {
                from_op: 1,
                to_op: 1,
            }],
        )
        .await;
        let self_acked = consensus.with_pipeline(|pipeline| {
            pipeline
                .entry_by_op(1)
                .map(|entry| entry.has_ack(consensus.replica()))
        });
        assert_eq!(self_acked, Some(recorded), "recorded={recorded}");
        drop(partition);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[compio::test]
async fn start_view_ack_waits_for_partition_wal_completion() {
    for durability in [Durability::Replicated, Durability::Persisted] {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "iggy-start-view-wal-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        // Boxed: the setup future carries a whole partition, and holding it
        // inline next to the test's own copy overflows the test thread's stack.
        let mut partition = Box::pin(primary_with_journaled_offset_prepare(
            &directory, durability,
        ))
        .await;
        dispatch_partition_journal_actions(
            partition.consensus(),
            &partition,
            &[VsrAction::SendPrepareOk {
                view: 0,
                from_op: 1,
                to_op: 1,
                target: 0,
                group: 42,
            }],
        )
        .await;
        let mut acknowledgments = Vec::new();
        partition
            .consensus()
            .drain_loopback_into(&mut acknowledgments);
        assert_eq!(
            acknowledgments.len(),
            usize::from(durability == Durability::Replicated),
            "replicated acks require WAL admission; persisted acks also wait for durability"
        );
        for _ in 0..100 {
            compio::runtime::time::sleep(Duration::from_millis(10)).await;
            partition.drive_persistence().await;
            partition
                .consensus()
                .drain_loopback_into(&mut acknowledgments);
            if !acknowledgments.is_empty() {
                break;
            }
        }
        assert_eq!(acknowledgments.len(), 1);
        drop(partition);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
