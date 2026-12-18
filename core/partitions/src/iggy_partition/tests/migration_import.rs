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

use super::linked_append::{hand_over, origin_batch};
use super::peer_log::polled;
use super::*;
use crate::inspection::{builtin_state_machines, recovered_import_end};
use crate::migration_import::{ImportFenceTarget, StoredOffsets};
use crate::partition_storage::clamp_consumer_offsets;
use crate::producer_state::{PRODUCERS_MAX, ProducerAdmission, ProducerBatch, ProducerEntry};
use crate::{LinkedAppendError, LinkedGap};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_OFFSETS;
use iggy_common::PollingStrategy;

#[compio::test]
async fn given_an_emptied_source_when_importing_a_consumers_offset_should_keep_its_position() {
    let mut partition = import_partition(test_partition());
    partition
        .register_builtin_state_machines()
        .expect("register fence");
    let offset = partition
        .imported_offset_request(ConsumerKind::Consumer, 3, 37)
        .expect("stored offset")
        .expect("a new position");
    let (sender, answer) = consensus::oneshot_channel();
    partition.on_request(offset, Some(sender)).await;
    commit_all(&mut partition).await;
    assert_eq!(answer.await.expect("offset reply").header().status, 0);
    clamp_consumer_offsets(&partition, partition.namespace())
        .await
        .expect("boot clamp");
    assert_eq!(partition.stored_offsets().consumers, vec![(3, 37)]);
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: partition.namespace().inner(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus.configuration_epoch(),
        start_offset: 37,
        next_offset: 37,
    };
    let invalid = partition
        .import_fence_request(target, 17)
        .expect("fence request");
    let (sender, answer) = consensus::oneshot_channel();
    partition.on_request(invalid, Some(sender)).await;
    assert_ne!(
        answer.await.expect("invalid fence reply").header().status,
        0
    );
    let valid = partition
        .import_fence_request(
            ImportFenceTarget {
                start_offset: 41,
                next_offset: 41,
                ..target
            },
            18,
        )
        .expect("valid fence");
    partition.on_request(valid, None).await;
    commit_all(&mut partition).await;
    assert_eq!(
        partition.import_fence().expect("fenced").target.next_offset,
        41
    );
    clamp_consumer_offsets(&partition, partition.namespace())
        .await
        .expect("boot clamp");
    assert_eq!(partition.stored_offsets().consumers, vec![(3, 37)]);
}

#[compio::test]
async fn given_an_emptied_source_when_fencing_should_preserve_the_next_offset_and_refuse_late_imports()
 {
    let mut partition = import_partition(test_partition());
    partition
        .register_builtin_state_machines()
        .expect("register fence");
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: partition.namespace().inner(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus.configuration_epoch(),
        start_offset: 41,
        next_offset: 41,
    };
    let request = partition
        .import_fence_request(target, 17)
        .expect("fence request");
    partition.on_request(request, None).await;
    assert!(!partition.takes_imports());
    commit_all(&mut partition).await;
    assert_eq!(
        partition.import_fence().expect("applied fence").target,
        target
    );
    assert_eq!(partition.migration_start_offset(), 41);
    assert_eq!(partition.migration_end_offset(), 41);
    assert!(!partition.takes_imports());
    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 1), LinkedGap::Refuse).await,
        Err(LinkedAppendError::NotLinked)
    );
    let (sender, refused) = consensus::oneshot_channel();
    let late = partition
        .imported_offset_request(ConsumerKind::Consumer, 3, 0)
        .expect("offset request")
        .expect("a new position");
    partition.on_request(late, Some(sender)).await;
    assert_ne!(refused.await.expect("late reply").header().status, 0);
    for expected in [41, 42] {
        let request = client_send(partition.namespace()).transmute_header(
            |mut original, header: &mut RoutedRequestHeader| {
                original.request = expected - 40;
                *header = original;
            },
        );
        partition.on_request(request, None).await;
        commit_all(&mut partition).await;
        assert_eq!(partition.offsets().commit_offset, expected);
    }
    let (last, count, _) = polled(&mut partition, PollingStrategy::first(), 100).await;
    let mut restarted = test_partition();
    restarted
        .register_builtin_state_machines()
        .expect("register fence after restart");
    let checkpoint = partition
        .machines_snapshot_at(3)
        .expect("checkpoint the fence");
    restarted
        .restore_machines(checkpoint.as_ref(), 3)
        .expect("restore the fence after metadata history pruning");
    assert_eq!(restarted.import_fence(), partition.import_fence());
    assert!(
        restarted
            .decode_received_batch(&retained_prepare(&partition, 2))
            .is_ok()
    );
    assert_eq!((last, count), (Some(42), 2));
}

#[compio::test]
async fn given_an_import_partition_when_a_client_sends_after_the_imported_batches_should_store_both_in_offset_order()
 {
    let mut partition = import_partition(test_partition());
    partition
        .register_builtin_state_machines()
        .expect("register fence");
    let imported = [origin_batch(100, 2), origin_batch(102, 1)];
    assert_eq!(
        hand_over(&mut partition, &imported[0], LinkedGap::Continue).await,
        Ok(())
    );
    assert_eq!(
        hand_over(&mut partition, &imported[1], LinkedGap::Refuse).await,
        Ok(())
    );

    let (denied, result) = consensus::oneshot_channel();
    partition
        .on_request(client_send(partition.namespace()), Some(denied))
        .await;
    assert_ne!(result.await.unwrap().header().status, 0);
    commit_all(&mut partition).await;
    assert_eq!(partition.migration_start_offset(), 100);
    fence_import(&mut partition, 103).await;
    let (sender, sent) = consensus::oneshot_channel();
    partition
        .on_request(client_send(partition.namespace()), Some(sender))
        .await;
    commit_all(&mut partition).await;

    assert_eq!(sent.await.unwrap().header().status, 0);
    assert_eq!(partition.offsets().commit_offset, 103);
    let (last, count, bytes) = polled(&mut partition, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(103), 4));
    assert_eq!(&bytes[..imported.concat().len()], imported.concat());
}

#[compio::test]
async fn given_an_import_partition_when_the_log_holds_messages_should_refuse_a_linked_batch_that_skips_offsets()
 {
    let mut partition = import_partition(test_partition());
    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 2), LinkedGap::Refuse).await,
        Ok(())
    );

    assert_eq!(
        hand_over(&mut partition, &origin_batch(5, 1), LinkedGap::Refuse).await,
        Err(LinkedAppendError::SkipsOffsets {
            base_offset: 5,
            next_offset: 2
        })
    );
}

#[compio::test]
async fn given_an_import_partition_when_a_backup_takes_imported_and_client_prepares_should_journal_both()
 {
    let (primary, _) = recording_partition_at(0, 3);
    let mut primary = import_partition(primary);
    primary
        .register_builtin_state_machines()
        .expect("register fence");
    assert_eq!(
        hand_over(&mut primary, &origin_batch(40, 2), LinkedGap::Continue).await,
        Ok(())
    );
    commit_all(&mut primary).await;
    fence_import(&mut primary, 42).await;
    primary
        .on_request(client_send(primary.namespace()), None)
        .await;
    assert_eq!(primary.consensus.sequencer().current_sequence(), 3);

    let (backup, _) = recording_partition_at(1, 3);
    let mut backup = import_partition(backup);
    backup
        .register_builtin_state_machines()
        .expect("register fence");
    backup.on_replicate(retained_prepare(&primary, 1)).await;
    backup.on_replicate(retained_prepare(&primary, 2)).await;
    backup.on_replicate(retained_prepare(&primary, 3)).await;

    assert_eq!(backup.consensus.sequencer().current_sequence(), 3);
    assert!(backup.log.journal().inner.repair_entry(3).is_some());
}

#[compio::test]
async fn given_a_geo_link_shadow_when_a_client_prepare_arrives_should_still_refuse_it() {
    let (backup, _) = recording_partition_at(1, 3);
    let mut backup = import_partition(backup);
    backup.set_linked(true);

    backup
        .on_replicate(stamped_segment_prepare(1, 0, 0, b"client", 1_000))
        .await;

    assert_eq!(backup.consensus.sequencer().current_sequence(), 0);
}

#[compio::test]
async fn given_an_import_partition_when_the_import_stores_offsets_without_an_owner_should_store_them()
 {
    let mut partition = import_partition(test_partition());
    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 5), LinkedGap::Refuse).await,
        Ok(())
    );
    commit_all(&mut partition).await;

    for (kind, id, offset) in [
        (ConsumerKind::ConsumerGroup, 7, 3),
        (ConsumerKind::Consumer, 2, 4),
        (ConsumerKind::ExternalGroup, 7, 1 << 40),
        (ConsumerKind::ExternalGroup, 1, 0),
    ] {
        let request = partition
            .imported_offset_request(kind, id, offset)
            .unwrap()
            .expect("a new position");
        let (sender, stored) = consensus::oneshot_channel();
        partition.on_request(request, Some(sender)).await;
        commit_all(&mut partition).await;
        assert_eq!(stored.await.unwrap().header().status, 0, "{kind:?} {id}");
        assert!(
            partition
                .imported_offset_request(kind, id, offset)
                .unwrap()
                .is_none()
        );
    }

    assert_eq!(
        partition.stored_offsets(),
        StoredOffsets {
            consumers: vec![(2, 4)],
            groups: vec![(7, 3)],
            external_groups: vec![(1, 0), (7, 1 << 40)],
        }
    );
}

#[compio::test]
async fn given_a_partition_without_an_import_when_the_import_stores_an_offset_should_refuse_it() {
    let mut partition = test_partition();
    partition
        .on_request(client_send(partition.namespace()), None)
        .await;
    commit_all(&mut partition).await;

    for kind in [
        ConsumerKind::ConsumerGroup,
        ConsumerKind::Consumer,
        ConsumerKind::ExternalGroup,
    ] {
        let request = partition
            .imported_offset_request(kind, 7, 0)
            .unwrap()
            .expect("a new position");
        let (sender, refused) = consensus::oneshot_channel();
        partition.on_request(request, Some(sender)).await;

        assert_eq!(
            refused.await.unwrap().header().status,
            IggyError::ConsumerGroupPartitionNotOwned(AUTO_COMMIT_CLIENT_ID, 0).as_code(),
            "{kind:?}"
        );
    }
    assert_eq!(partition.stored_offsets(), StoredOffsets::default());
}

#[compio::test]
async fn given_offset_growth_during_capture_when_sealing_should_refuse_each_oversized_table() {
    let partition = test_partition();
    let limit = u32::try_from(MAX_IMPORT_OFFSETS).unwrap();
    for kind in [
        ConsumerKind::Consumer,
        ConsumerKind::ConsumerGroup,
        ConsumerKind::ExternalGroup,
    ] {
        let offsets = &partition.durable_consumer_offsets;
        offsets.clear();
        for id in 0..limit {
            let _created = offsets.record_explicit(kind, id, 7, 7);
        }
        assert!(partition.migration_offsets_fit());
        assert!(offsets.record_explicit(kind, limit, 8, 8));
        assert!(!partition.migration_offsets_fit(), "{kind:?}");
        assert_eq!(offsets.count(kind), MAX_IMPORT_OFFSETS + 1);
    }
}

fn import_partition<B: MessageBus>(mut partition: IggyPartition<B>) -> IggyPartition<B> {
    partition.set_runtime_options(server_common::PartitionRuntimeOptions {
        migration_import: true,
        topic: partition.runtime_options(),
    });
    partition
}

fn client_send(namespace: IggyNamespace) -> Message<RoutedRequestHeader> {
    let mut send = checksumless_send_request(namespace, 1);
    send.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(namespace, 0));
    send
}

/// Commit every prepare. The batches stay in the journal, where a poll reads
/// them: a partition without files has nowhere else to read them from.
async fn commit_all<B: MessageBus>(partition: &mut IggyPartition<B>) {
    let config = PartitionsConfig {
        messages_required_to_save: 10_000,
        ..repair_config()
    };
    let head = partition.consensus.sequencer().current_sequence();
    partition.consensus.advance_commit_max(head);
    for _ in 0..=head {
        if partition.consensus.commit_min() == head || partition.fatal().is_some() {
            break;
        }
        partition.commit_journal(&config).await;
    }
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert_eq!(partition.consensus.commit_min(), head);
}

async fn fence_import<B: MessageBus>(partition: &mut IggyPartition<B>, next_offset: u64) {
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: partition.namespace().inner(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus.configuration_epoch(),
        start_offset: if partition.mint_frontier() == 0 {
            next_offset
        } else {
            partition.migration_start_offset()
        },
        next_offset,
    };
    let request = partition
        .import_fence_request(target, 17)
        .expect("fence request");
    partition.on_request(request, None).await;
    commit_all(partition).await;
    assert_eq!(partition.import_fence().expect("fenced").target, target);
}

#[compio::test]
async fn given_an_offset_pending_when_fencing_should_wait_for_the_prior_commit() {
    let mut partition = import_partition(test_partition_with_pipeline(
        3,
        LocalPipeline::with_capacities(1, 3),
    ));
    partition
        .register_builtin_state_machines()
        .expect("register fence");
    let offset = partition
        .imported_offset_request(ConsumerKind::Consumer, 3, 7)
        .expect("stored offset")
        .expect("a new position");
    partition.on_request(offset, None).await;
    assert!(matches!(
        partition.imported_offset_request(ConsumerKind::Consumer, 3, 7),
        Err(IggyError::TransientNotAccepted)
    ));
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: partition.namespace().inner(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus.configuration_epoch(),
        start_offset: 10,
        next_offset: 10,
    };
    let request = partition
        .import_fence_request(target, 17)
        .expect("fence request");
    let (sender, answer) = consensus::oneshot_channel();
    partition.on_request(request, Some(sender)).await;
    assert_eq!(
        answer.await.expect("reply").header().status,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(partition.consensus.sequencer().current_sequence(), 1);
    assert_eq!(partition.import_fence(), None);
    commit_all(&mut partition).await;
    fence_import(&mut partition, target.next_offset).await;
    assert!(!partition.takes_imports());
}

#[compio::test]
async fn given_a_local_poll_when_exporting_offsets_should_only_return_committed_positions() {
    let mut partition = test_partition_with_replicas(3);
    let consumer = PollingConsumer::Consumer(7, 0);
    let result = poll_read_result(&partition, consumer, true, Some(0));
    let _completion = partition.complete_poll(result).expect("local poll");
    assert_eq!(partition.get_consumer_offset(consumer), Some(0));
    assert_eq!(partition.stored_offsets(), StoredOffsets::default());
}

#[compio::test]
async fn given_an_offset_ahead_of_new_data_when_fencing_should_refuse_the_inconsistent_import() {
    let mut partition = import_partition(test_partition());
    partition
        .register_builtin_state_machines()
        .expect("fence machine");
    let offset = partition
        .imported_offset_request(ConsumerKind::Consumer, 3, 37)
        .expect("offset")
        .expect("a new position");
    partition.on_request(offset, None).await;
    commit_all(&mut partition).await;
    assert!(matches!(
        partition.imported_offset_request(ConsumerKind::Consumer, 3, 7),
        Err(IggyError::ClusterRequestMismatch)
    ));
    hand_over(&mut partition, &origin_batch(0, 6), LinkedGap::Refuse)
        .await
        .expect("batch");
    commit_all(&mut partition).await;
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: partition.namespace().inner(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus.configuration_epoch(),
        start_offset: 0,
        next_offset: 6,
    };
    let fence = partition.import_fence_request(target, 17).expect("fence");
    let (sender, answer) = consensus::oneshot_channel();
    partition.on_request(fence, Some(sender)).await;
    commit_all(&mut partition).await;
    assert_eq!(
        answer.await.expect("reply").header().status,
        IggyError::InvalidCommand.as_code()
    );
    assert_eq!(partition.import_fence(), None);
}

#[compio::test]
async fn given_an_empty_import_when_transferring_should_keep_offsets_before_and_after_the_fence() {
    for fenced in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let receiver_directory = tempfile::tempdir().unwrap();
        let (origin, _) = recording_partition_at(0, 3);
        let mut origin = Box::new(import_partition(origin));
        origin.register_builtin_state_machines().unwrap();
        origin.set_partition_dir(directory.path().to_string_lossy().into_owned());
        for (kind, id) in [
            (ConsumerKind::Consumer, 3),
            (ConsumerKind::ConsumerGroup, 5),
        ] {
            let request = origin
                .imported_offset_request(kind, id, 37)
                .unwrap()
                .expect("a new position");
            origin.on_request(request, None).await;
            commit_all(&mut origin).await;
        }
        if fenced {
            fence_import(&mut origin, 41).await;
        }
        let offer = origin.state_transfer_offer(&repair_config()).await.unwrap();
        let (receiver, _) = recording_partition_at(1, 3);
        let mut receiver = Box::new(import_partition(receiver));
        receiver.register_builtin_state_machines().unwrap();
        receiver.set_partition_dir(receiver_directory.path().to_string_lossy().into_owned());
        set_offset_dirs_under(&mut receiver, receiver_directory.path());
        receiver
            .install_state_transfer(
                &repair_config(),
                offer.commit_op,
                Vec::new(),
                &offer.offsets.1,
            )
            .await
            .unwrap();
        assert_eq!(
            receiver.stored_offsets().consumers,
            vec![(3, 37)],
            "fenced {fenced}"
        );
        assert_eq!(
            receiver.stored_offsets().groups,
            vec![(5, 37)],
            "fenced {fenced}"
        );
        assert_eq!(receiver.migration_end_offset(), if fenced { 41 } else { 0 });
    }
}

#[compio::test]
async fn given_an_import_fence_when_preflighting_should_use_only_committed_fences() {
    let mut origin = import_partition(test_partition_with_replicas(3));
    origin.register_builtin_state_machines().unwrap();
    let target = ImportFenceTarget {
        operation_id: 17,
        namespace: origin.namespace().inner(),
        incarnation: origin.created_revision(),
        configuration_epoch: origin.consensus().configuration_epoch(),
        start_offset: 41,
        next_offset: 41,
    };
    let request = origin.import_fence_request(target, 17).unwrap();
    origin.on_request(request, None).await;
    let prepares = [retained_prepare(&origin, 1)];
    commit_all(&mut origin).await;
    let empty = builtin_state_machines().unwrap();
    assert_eq!(recovered_import_end(&empty, &prepares, 0, 0), None);
    assert_eq!(recovered_import_end(&empty, &prepares, 0, 1), Some(41));
    assert_eq!(
        recovered_import_end(origin.state_machines(), &[], 1, 1),
        Some(41)
    );
    assert_eq!(recovered_import_end(&empty, &[], 0, 0), None);
}

#[compio::test]
async fn given_a_missing_import_prefix_when_fencing_should_refuse_even_if_the_end_matches() {
    for empty in [true, false] {
        let mut partition = import_partition(test_partition());
        partition
            .register_builtin_state_machines()
            .expect("fence machine");
        if !empty {
            hand_over(&mut partition, &origin_batch(40, 2), LinkedGap::Continue)
                .await
                .unwrap();
            commit_all(&mut partition).await;
        }
        let target = ImportFenceTarget {
            operation_id: 17,
            namespace: partition.namespace().inner(),
            incarnation: partition.created_revision(),
            configuration_epoch: partition.consensus.configuration_epoch(),
            start_offset: 39,
            next_offset: 42,
        };
        let request = partition.import_fence_request(target, 17).expect("fence");
        let (sender, answer) = consensus::oneshot_channel();
        partition.on_request(request, Some(sender)).await;
        commit_all(&mut partition).await;
        assert_eq!(
            answer.await.unwrap().header().status,
            IggyError::InvalidCommand.as_code()
        );
        assert_eq!(partition.import_fence(), None);
    }
}

#[compio::test]
async fn given_a_retained_producer_when_importing_should_keep_wrapped_sequences_and_original_offsets()
 {
    let mut source = test_partition();
    let batches = [
        ProducerBatch {
            first_sequence: BatchProducer::SEQUENCE_MAX,
            last_sequence: 0,
            base_offset: 4,
        },
        ProducerBatch {
            first_sequence: 1,
            last_sequence: 1,
            base_offset: 6,
        },
    ];
    let entry = ProducerEntry::restored(2, 4500, &batches).unwrap();
    source.restore_producers(vec![(44, entry)]);
    let encoded = source.migration_producers().expect("bounded table");
    let mut target = import_partition(test_partition());
    target.register_builtin_state_machines().unwrap();
    let fence = ImportFenceTarget {
        operation_id: 17,
        namespace: target.namespace().inner(),
        incarnation: target.created_revision(),
        configuration_epoch: target.consensus.configuration_epoch(),
        start_offset: 7,
        next_offset: 7,
    };
    for malformed in [&encoded[..encoded.len() - 1], &[0; 4][..]] {
        assert!(
            target
                .import_fence_with_producers(fence, 17, malformed)
                .is_none()
        );
    }
    let request = target
        .import_fence_with_producers(fence, 17, &encoded)
        .unwrap();
    target.on_request(request, None).await;
    assert!(!target.holds_producers());
    commit_all(&mut target).await;
    assert_eq!(target.producer_entries(), source.producer_entries());
    assert_eq!(target.migration_producers(), Some(encoded));
    let restored = target.producer_entries()[0].1;
    assert_eq!(
        restored.check(
            BatchProducer::new(44, 2, BatchProducer::SEQUENCE_MAX).unwrap(),
            2
        ),
        ProducerAdmission::Duplicate { base_offset: 4 }
    );
    assert_eq!(
        restored.check(BatchProducer::new(44, 1, 0).unwrap(), 1),
        ProducerAdmission::StaleEpoch
    );
    assert_eq!(
        restored.check(BatchProducer::new(44, 2, 2).unwrap(), 1),
        ProducerAdmission::Append
    );
    assert!(target.import_fence_request(fence, 18).is_none());
}

#[compio::test]
async fn given_a_full_producer_table_when_exporting_should_refuse_an_oversized_section_without_mutation()
 {
    let mut partition = test_partition();
    let entry = ProducerEntry::restored(3, 7000, &[ProducerBatch::default()]).unwrap();
    let table = (0..PRODUCERS_MAX)
        .map(|id| (u64::try_from(id).unwrap(), entry))
        .collect::<Vec<_>>();
    partition.restore_producers(table.clone());
    assert!(partition.migration_producers().is_none());
    assert_eq!(partition.producer_entries(), table);
}
