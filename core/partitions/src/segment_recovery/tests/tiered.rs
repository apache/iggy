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

//! Boot rules for a partition whose chain records segments that left the disk.

use super::segment_recovery_tests::{
    FIXTURE_TIMESTAMP, PARTITION_ID, SEGMENT_MAX_SIZE, STREAM_ID, TOPIC_ID, encoded_batch,
    index_entry, prepare_partition_dir, test_config, write_segment,
};
use super::*;
use crate::remote_segments::index_file_name;
use crate::segment_anchor::{SegmentAnchor, anchor_path, write_anchor};
use crate::segment_chain::{
    HEADER_SIZE, HashSource, RECORD_SIZE, append_record, chain_path, create_chain,
};
use crate::state_transfer::LocalExpiry;
use crate::{ChainLoss, ConsumerBarrier, LocalFront, PartitionPersistence, chain_loss};
use consensus::{LocalPipeline, VsrConsensus};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};
use iggy_common::TopicRuntimeOptions;
use journal::partition_journal::{PARTITION_WAL_BYTES_MAX, SegmentPosition};
use journal::{DurableAppend, PartitionPrepareJournal};
use message_bus::IggyMessageBus;
use server_common::Message;
use std::fs;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tempfile::{TempDir, tempdir};

const PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: STREAM_ID as u64,
    topic_id: TOPIC_ID as u64,
    partition_id: PARTITION_ID as u64,
    created_revision: 5,
};

const MESSAGES_PER_SEGMENT: u64 = 3;

/// Three contiguous local segments, the last one active.
const STARTS: [u64; 3] = [0, 3, 6];

struct Fixture {
    _root: TempDir,
    config: PartitionsConfig,
    directory: String,
    starts: Vec<u64>,
    logs: Vec<Vec<u8>>,
}

fn fixture() -> Fixture {
    fixture_at(&STARTS)
}

#[compio::test]
async fn given_a_missing_first_log_before_trim_when_reopening_should_require_a_remote_record() {
    for evicted in [false, true] {
        let fixture = fixture_at(&[0, 3]);
        let first = fixture.record(0);
        let mut records = vec![ChainRecord::Sealed(first)];
        if evicted {
            records.push(ChainRecord::Remote(first));
        }
        fixture.write_chain(&records).await;
        fixture.checkpoint_wal_at(1).await;
        fixture.unlink_log(0);

        let inspection = fixture.inspect_wal(true).await;
        let result = fixture.reopen_wal(true).await;
        if evicted {
            assert_eq!(inspection.unwrap().remote_segments, [first]);
            assert_eq!(
                layout(&result.unwrap()),
                [
                    (0, 2, SegmentLocation::Remote),
                    (3, 5, SegmentLocation::Local),
                ]
            );
        } else {
            assert!(matches!(
                inspection,
                Err(SegmentInspectionError::Recovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::MissingSealedSegment { start_offset: 0 },
                        ..
                    }
                ))
            ));
            assert!(matches!(
                result,
                Err(PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::MissingSealedSegment { start_offset: 0 },
                    ..
                })
            ));
        }
        assert_eq!(fs::read(fixture.messages_path(3)).unwrap(), fixture.logs[1]);
    }
}

#[compio::test]
async fn given_an_unsealed_checkpoint_when_its_public_log_is_missing_should_require_its_tiered_data()
 {
    for (full, tiered_storage) in [(false, true), (true, true), (true, false)] {
        let mut fixture = fixture_at(&[0, 3]);
        let cursor_bytes = fixture.logs[1].len() as u64;
        if full {
            fixture.config.segment_size = IggyByteSize::from(cursor_bytes);
        }
        fixture
            .write_chain(&[ChainRecord::Sealed(fixture.record(0))])
            .await;
        fixture.checkpoint_wal_at(1).await;
        fixture.unlink_log(3);
        let retained = fixture.wal_directory().join("segment-0-3.log");
        assert_eq!(fs::read(&retained).unwrap(), fixture.logs[1]);

        let inspection = fixture.inspect_wal(tiered_storage).await;
        assert!(!Path::new(&fixture.messages_path(3)).exists());
        let recovered = fixture
            .reopen_wal(tiered_storage)
            .await
            .map(|log| layout(&log));
        if full {
            let SegmentInspectionError::Recovery(error) = inspection.unwrap_err() else {
                panic!("expected the missing checkpoint to be refused during planning");
            };
            for error in [error, recovered.unwrap_err()] {
                assert!(
                    matches!(
                        error,
                        PartitionRecoveryError::Refused {
                            reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                                start_offset: 3, validated_bytes: 0, expected_bytes,
                            },
                            ..
                        } if expected_bytes == cursor_bytes
                    ),
                    "{error}"
                );
            }
            assert!(!Path::new(&fixture.messages_path(3)).exists());
        } else {
            let inspection = inspection.unwrap();
            assert_eq!((inspection.messages, inspection.next_offset), (6, Some(6)));
            assert_eq!(
                recovered.unwrap(),
                [
                    (0, 2, SegmentLocation::Local),
                    (3, 5, SegmentLocation::Local)
                ]
            );
            assert_eq!(fs::read(fixture.messages_path(3)).unwrap(), fixture.logs[1]);
        }
        assert_eq!(fs::read(retained).unwrap(), fixture.logs[1]);
        assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    }
}

#[compio::test]
async fn given_a_full_local_checkpoint_when_retention_removes_the_log_should_keep_it_retired() {
    let mut fixture = fixture_at(&[0]);
    fixture.config.segment_size = IggyByteSize::from(fixture.logs[0].len() as u64);
    fixture.checkpoint_wal_at(0).await;
    fixture.unlink_log(0);

    let inspection = fixture.inspect_wal(false).await.unwrap();
    assert_eq!(
        (inspection.local_segments, inspection.next_offset),
        (0, None)
    );
    assert!(fixture.reopen_wal(false).await.unwrap().segments.is_empty());
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

#[compio::test]
async fn given_local_retention_without_a_header_when_enabling_tiering_should_recover_the_wal_successor()
 {
    Box::pin(recover_after_local_retention(false)).await;
}

#[compio::test]
async fn given_local_retention_with_an_empty_header_when_enabling_tiering_should_recover_the_wal_successor()
 {
    Box::pin(recover_after_local_retention(true)).await;
}

#[compio::test]
async fn given_an_expired_underfilled_checkpoint_when_enabling_tiering_should_require_the_exact_expiry()
 {
    let fixture = fixture_at(&[]);
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let first = encoded_batch(0, 1);
    let successor = encoded_batch(1, 1);
    let mut journal = PartitionPrepareJournal::open(
        &fixture.wal_directory(),
        namespace.inner(),
        PREFIX.created_revision,
    )
    .await
    .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), 2 * first.len() as u64, None)
        .await
        .unwrap();
    let prepare = send_prepare(namespace, 1, 0, &first);
    let parent = prepare.header().checksum;
    journal.append(prepare.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    assert!(!journal.segment_checkpoint_is_full());
    let roll = control_prepare(namespace, 2, parent, 1);
    let parent = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    journal
        .append(send_prepare(namespace, 3, parent, &successor).into_frozen())
        .await
        .unwrap();
    drop(journal);

    fixture.unlink_log(0);
    fixture.write_chain(&[]).await;
    let missing_checkpoint = |result| {
        assert!(matches!(
            result,
            Err(SegmentInspectionError::Recovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                        start_offset: 0,
                        validated_bytes: 0,
                        ..
                    },
                    ..
                }
            ))
        ));
    };
    missing_checkpoint(fixture.inspect_wal_with_replicas(true, 1).await);

    let mut expiry = LocalExpiry {
        group: namespace.inner(),
        incarnation: PREFIX.created_revision,
        start: 0,
        through: 1,
    };
    expiry.replace(&fixture.directory).await.unwrap();
    missing_checkpoint(fixture.inspect_wal_with_replicas(true, 1).await);

    expiry.through = 0;
    expiry.replace(&fixture.directory).await.unwrap();
    missing_checkpoint(fixture.inspect_wal_with_replicas(true, 3).await);
    for _ in 0..2 {
        let inspection = fixture.inspect_wal_with_replicas(true, 1).await.unwrap();
        assert_eq!((inspection.first_start, inspection.messages), (Some(1), 0));
        let (evidence, mut wal, _) = fixture
            .open_wal(namespace, crate::WalStorage::new(fixture.config.disk_io))
            .await;
        let recovered = Box::pin(load_wal_segments(
            &fixture.config,
            namespace,
            fixture.runtime(true),
            &PartitionStats::default(),
            Rc::get_mut(&mut wal).unwrap(),
            evidence,
            None,
        ))
        .await
        .unwrap();
        assert_eq!(recovered.first_start, Some(1));
        assert_eq!(fs::read(fixture.messages_path(1)).unwrap(), successor);
        assert!(!Path::new(&fixture.messages_path(0)).exists());
    }
}

async fn recover_after_local_retention(header: bool) {
    let mut fixture = fixture_at(&[]);
    let first = encoded_batch(0, 1);
    let successor = encoded_batch(1, 1);
    fixture.config.segment_size = IggyByteSize::from(first.len() as u64);
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    checkpoint_first_message(&fixture, namespace, &first, &successor).await;
    fixture.unlink_log(0);
    if header {
        fixture.write_chain(&[]).await;
    }
    let inspected = fixture.inspect_wal_with_replicas(true, 1).await.unwrap();
    assert_eq!(fs::read(fixture.messages_path(1)).unwrap(), successor);
    assert!(!Path::new(&fixture.messages_path(0)).exists());
    assert_eq!((inspected.first_start, inspected.messages), (Some(1), 0));
    assert_eq!(inspected.missing_chain, !header);
    if inspected.missing_chain {
        assert_eq!(chain_loss(&singleton_front(&inspected)), ChainLoss::Fresh);
    }
    assert_eq!(inspected.repairs, []);
    let (evidence, mut wal, prepares) = fixture
        .open_wal(namespace, crate::WalStorage::new(fixture.config.disk_io))
        .await;
    let recovered = Box::pin(load_wal_segments(
        &fixture.config,
        namespace,
        fixture.runtime(true),
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        None,
    ))
    .await
    .unwrap();
    assert_eq!(recovered.first_start, Some(1));
    assert_eq!(fs::read(fixture.messages_path(1)).unwrap(), successor);
    assert!(!Path::new(&fixture.messages_path(0)).exists());
    assert_eq!((wal.checkpoint_op(), wal.head()), (1, 2));
    assert_eq!(wal.segment_checkpoint().unwrap().start_offset, 0);
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut partition = crate::IggyPartition::<IggyMessageBus>::new(Arc::default(), consensus);
    partition.set_created_revision(PREFIX.created_revision);
    partition.set_partition_dir(fixture.directory.clone());
    partition.set_runtime_options(fixture.runtime(true));
    partition.enable_tiering(PREFIX);
    crate::hydrate_partition_log(
        &mut partition,
        &fixture.directory,
        STREAM_ID,
        TOPIC_ID,
        PARTITION_ID,
        recovered,
    )
    .await
    .unwrap();
    crate::ensure_initial_segment(
        &mut partition,
        &fixture.config,
        namespace,
        true,
        wal.segment_checkpoint().map(|cursor| cursor.next_offset),
    )
    .await
    .unwrap();
    assert_eq!(partition.log.active_segment().start_offset, 1);
    assert_eq!(partition.log.active_segment().size, IggyByteSize::default());
    partition.set_offset_space_used(true);
    partition
        .open_persistence_with_recovered(
            PARTITION_WAL_BYTES_MAX,
            Duration::ZERO,
            Some((wal, prepares)),
        )
        .await
        .unwrap();
    let replayed = partition.log.journal().inner.repair_entry(2).unwrap();
    assert_eq!(
        &replayed.as_slice()[size_of::<PrepareHeader>()..],
        successor
    );
    assert_eq!(partition.log.journal().info.messages_count, 1);
    assert_eq!(partition.log.journal().info.current_offset, 1);
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

async fn checkpoint_first_message(
    fixture: &Fixture,
    namespace: IggyNamespace,
    first: &[u8],
    successor: &[u8],
) {
    let directory = fixture.wal_directory();
    let mut journal =
        PartitionPrepareJournal::open(&directory, namespace.inner(), PREFIX.created_revision)
            .await
            .unwrap();
    journal
        .enable_segment_storage(SegmentPosition::default(), first.len() as u64, None)
        .await
        .unwrap();
    let mut parent = 0;
    for (op, body) in [(1, first), (2, successor)] {
        let prepare = send_prepare(namespace, op, parent, body);
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    journal.checkpoint(1).await.unwrap();
    assert!(journal.segment_checkpoint_is_full());
    assert_eq!(journal.segment_checkpoint().unwrap().start_offset, 0);
}

fn send_prepare(
    namespace: IggyNamespace,
    op: u64,
    parent: u128,
    body: &[u8],
) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>() + body.len();
    let mut prepare = Message::<PrepareHeader>::new(size);
    prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(body);
    prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::SendMessages;
        header.group = namespace.inner();
        header.cluster = 1;
        header.op = op;
        header.parent = parent;
        header.partition_incarnation = PREFIX.created_revision;
        header.timestamp = FIXTURE_TIMESTAMP;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}

#[compio::test]
async fn given_a_replicated_send_when_the_checkpoint_is_missing_should_require_a_commit_witness() {
    for committed in [false, true] {
        verify_replicated_successor(Operation::SendMessages, committed).await;
    }
}

#[compio::test]
async fn given_a_replicated_roll_when_the_checkpoint_is_missing_should_require_a_commit_witness() {
    for committed in [true, false] {
        verify_replicated_successor(Operation::RollSegment, committed).await;
    }
}

async fn verify_replicated_successor(operation: Operation, committed: bool) {
    let mut fixture = fixture_at(&[0]);
    fixture.config.segment_size = IggyByteSize::from(fixture.logs[0].len() as u64);
    fixture.checkpoint_wal_at(0).await;
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let mut journal = PartitionPrepareJournal::open(
        &fixture.wal_directory(),
        namespace.inner(),
        PREFIX.created_revision,
    )
    .await
    .unwrap();
    let prepare = if operation == Operation::RollSegment {
        control_prepare(namespace, 1, 0, 0)
    } else {
        send_prepare(namespace, 1, 0, &encoded_batch(3, 1))
    };
    let checksum = prepare.header().checksum;
    journal.append(prepare.into_frozen()).await.unwrap();
    if committed {
        journal
            .append(control_prepare(namespace, 2, checksum, 1).into_frozen())
            .await
            .unwrap();
    }
    drop(journal);
    fixture.unlink_log(0);
    fixture.write_chain(&[]).await;
    let inspected = fixture.inspect_wal(true).await;
    let recovered = fixture.reopen_wal(true).await;
    if committed {
        assert_eq!(inspected.unwrap().first_start, Some(3), "{operation:?}");
        assert_eq!(recovered.unwrap().first_start, Some(3));
    } else {
        assert!(
            matches!(
                inspected,
                Err(SegmentInspectionError::Recovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                            start_offset: 0,
                            ..
                        },
                        ..
                    }
                ))
            ),
            "{operation:?}: {inspected:?}"
        );
        assert!(
            matches!(
                recovered,
                Err(PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                        start_offset: 0,
                        ..
                    },
                    ..
                })
            ),
            "{operation:?}"
        );
    }
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

fn control_prepare(
    namespace: IggyNamespace,
    op: u64,
    parent: u128,
    commit: u64,
) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.group = namespace.inner();
        header.cluster = 1;
        header.op = op;
        header.parent = parent;
        header.commit = commit;
        header.partition_incarnation = PREFIX.created_revision;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}

#[compio::test]
async fn given_no_public_logs_when_expiry_matches_only_the_checkpoint_should_require_a_full_wal_tail()
 {
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    for successor in [false, true] {
        let mut fixture = fixture_at(&[0]);
        if successor {
            fixture.config.segment_size = IggyByteSize::from(fixture.logs[0].len() as u64);
        }
        fixture.checkpoint_wal_at(0).await;
        if successor {
            let mut journal = PartitionPrepareJournal::open(
                &fixture.wal_directory(),
                namespace.inner(),
                PREFIX.created_revision,
            )
            .await
            .unwrap();
            let prepare = send_prepare(namespace, 1, 0, &encoded_batch(3, 1));
            journal.append(prepare.into_frozen()).await.unwrap();
            drop(journal);
            fixture.unlink_log(3);
        }
        fixture.unlink_log(0);
        LocalExpiry {
            group: namespace.inner(),
            incarnation: PREFIX.created_revision,
            start: 0,
            through: 2,
        }
        .replace(&fixture.directory)
        .await
        .unwrap();
        assert!(
            !WalRecoveryEvidence::has_expired_wal_tail(
                &fixture.directory,
                namespace,
                PREFIX.created_revision
            )
            .await
            .unwrap()
        );
        // Writable recovery could re-link a private body in either case.
        assert!(!Path::new(&fixture.messages_path(0)).exists());
        assert!(!Path::new(&fixture.messages_path(3)).exists());
    }
}

#[compio::test]
async fn given_exact_expiry_and_a_swept_empty_tail_when_the_chain_is_missing_should_recreate_the_front()
 {
    let mut fixture = fixture_at(&[0]);
    fixture.config.segment_size = IggyByteSize::from(fixture.logs[0].len() as u64);
    fixture.checkpoint_wal_at(0).await;
    fixture.unlink_log(0);
    fs::remove_file(fixture.index_path(0)).unwrap();
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    LocalExpiry {
        group: namespace.inner(),
        incarnation: PREFIX.created_revision,
        start: 0,
        through: 2,
    }
    .replace(&fixture.directory)
    .await
    .unwrap();
    assert!(
        holds_neither_chain_nor_log(&fixture.config, namespace)
            .await
            .unwrap()
    );
    fs::write(fixture.messages_path(3), []).unwrap();
    assert!(
        !holds_neither_chain_nor_log(&fixture.config, namespace)
            .await
            .unwrap()
    );
    let inspected = fixture.inspect_wal(true).await.unwrap();
    assert!(Path::new(&fixture.messages_path(3)).exists());
    let recovered = fixture.reopen_wal(true).await.unwrap();
    assert_eq!(
        (inspected.first_start, recovered.first_start),
        (Some(3), Some(3))
    );
    assert_eq!(chain_loss(&singleton_front(&inspected)), ChainLoss::Fresh);
    assert!(!Path::new(&fixture.messages_path(3)).exists());
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace.inner(),
        IggyMessageBus::new(0),
        LocalPipeline::new(),
    );
    let mut partition = crate::IggyPartition::<IggyMessageBus>::new(Arc::default(), consensus);
    let front = recovered.first_start;
    crate::hydrate_partition_log(
        &mut partition,
        &fixture.directory,
        STREAM_ID,
        TOPIC_ID,
        PARTITION_ID,
        recovered,
    )
    .await
    .unwrap();
    crate::ensure_initial_segment(&mut partition, &fixture.config, namespace, true, front)
        .await
        .unwrap();
    assert_eq!(partition.log.active_segment().start_offset, 3);
    assert_eq!(fs::metadata(fixture.messages_path(3)).unwrap().len(), 0);
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

#[compio::test]
async fn given_a_full_checkpoint_without_a_successor_when_enabling_tiering_should_require_matching_local_expiry()
 {
    let mut fixture = fixture_at(&[0]);
    let size = fixture.logs[0].len() as u64;
    fixture.config.segment_size = IggyByteSize::from(size);
    fixture.checkpoint_wal_at(0).await;
    fixture.unlink_log(0);
    fs::remove_file(fixture.index_path(0)).unwrap();
    fixture.write_chain(&[]).await;
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let expiry = LocalExpiry {
        group: namespace.inner(),
        incarnation: PREFIX.created_revision,
        start: 0,
        through: 2,
    };
    for proof in [
        None,
        Some(LocalExpiry {
            group: expiry.group + 1,
            ..expiry
        }),
        Some(LocalExpiry {
            incarnation: expiry.incarnation + 1,
            ..expiry
        }),
        Some(LocalExpiry {
            through: 1,
            ..expiry
        }),
        Some(LocalExpiry {
            through: 3,
            ..expiry
        }),
        Some(expiry),
    ] {
        if let Some(proof) = proof {
            proof.replace(&fixture.directory).await.unwrap();
        }
        let inspection = fixture.inspect_wal(true).await;
        let reopened = fixture.reopen_wal(true).await;
        if proof == Some(expiry) {
            let inspection = inspection.unwrap();
            let reopened = reopened.unwrap();
            assert_eq!(
                (inspection.first_start, reopened.first_start),
                (Some(3), Some(3))
            );
            assert_eq!(inspection.local_segments, 0);
            assert_eq!(layout(&reopened), []);
        } else {
            let SegmentInspectionError::Recovery(error) = inspection.unwrap_err() else {
                panic!("expected checkpoint refusal")
            };
            for error in [error, reopened.err().unwrap()] {
                assert!(
                    matches!(
                        error,
                        PartitionRecoveryError::Refused {
                            reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                                start_offset: 0, validated_bytes: 0, expected_bytes,
                            },
                            ..
                        } if expected_bytes == size
                    ),
                    "{error}"
                );
            }
        }
        assert!(!Path::new(&fixture.messages_path(0)).exists());
    }
}

#[compio::test]
async fn given_a_live_local_predecessor_when_the_full_cursor_is_missing_should_refuse_despite_a_wal_successor()
 {
    let mut fixture = fixture_at(&[0, 3]);
    fixture.config.segment_size = IggyByteSize::from(fixture.logs[1].len() as u64);
    fixture.checkpoint_wal_at(1).await;
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let mut journal = PartitionPrepareJournal::open(
        &fixture.wal_directory(),
        namespace.inner(),
        PREFIX.created_revision,
    )
    .await
    .unwrap();
    let successor = encoded_batch(6, 1);
    let prepare = send_prepare(namespace, 1, 0, &successor);
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    fixture.unlink_log(3);
    fixture.write_chain(&[]).await;
    let inspected = fixture.inspect_wal(true).await;
    let reopened = fixture.reopen_wal(true).await;
    let SegmentInspectionError::Recovery(error) = inspected.unwrap_err() else {
        panic!("expected a checkpoint refusal")
    };
    for error in [error, reopened.err().unwrap()] {
        assert!(
            matches!(
                error,
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::CheckpointSizeMismatch {
                        start_offset: 3,
                        ..
                    },
                    ..
                }
            ),
            "{error}"
        );
    }
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert_eq!(fs::read(fixture.messages_path(6)).unwrap(), successor);
    assert!(!Path::new(&fixture.messages_path(3)).exists());
}

#[compio::test]
async fn given_a_remote_prefix_and_an_empty_wal_cursor_when_reopening_should_keep_both() {
    let fixture = fixture_at(&[0]);
    let first = fixture.record(0);
    fixture
        .write_chain(&[ChainRecord::Sealed(first), ChainRecord::Remote(first)])
        .await;
    let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
    let mut wal = PartitionPrepareJournal::open(
        &fixture.wal_directory(),
        namespace.inner(),
        PREFIX.created_revision,
    )
    .await
    .unwrap();
    wal.enable_segment_storage(
        SegmentPosition {
            start_offset: 3,
            next_offset: 3,
            ..Default::default()
        },
        fixture.config.segment_size.as_bytes_u64(),
        None,
    )
    .await
    .unwrap();
    drop(wal);
    fixture.unlink_log(0);
    let inspected = fixture.inspect_wal(true).await.unwrap();
    assert_eq!(inspected.remote_segments, [first]);
    let recovered = fixture.reopen_wal(true).await.unwrap();
    assert_eq!(
        layout(&recovered),
        [
            (0, 2, SegmentLocation::Remote),
            (3, 3, SegmentLocation::Local)
        ]
    );
    assert_eq!(recovered.segments[1].segment.size, IggyByteSize::default());
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

#[compio::test]
async fn given_a_log_past_its_seal_before_trim_when_reopening_should_refuse_before_the_wal_cursor()
{
    let fixture = fixture_at(&[0, 6]);
    fixture
        .write_chain(&[ChainRecord::Sealed(fixture.record(0))])
        .await;
    fixture.checkpoint_wal_at(1).await;
    let bytes = [fixture.logs[0].as_slice(), &encoded_batch(3, 3)].concat();
    fs::write(fixture.messages_path(0), &bytes).unwrap();

    assert!(matches!(
        fixture.inspect_wal(true).await,
        Err(SegmentInspectionError::Recovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::UntrimmedSegmentTooLong {
                    start_offset: 0,
                    end_offset: 5,
                    expected_end: 2,
                },
                ..
            }
        ))
    ));
    assert!(matches!(
        fixture.reopen_wal(true).await,
        Err(PartitionRecoveryError::Refused {
            reason: PartitionRecoveryRefusal::UntrimmedSegmentTooLong {
                start_offset: 0,
                end_offset: 5,
                expected_end: 2,
            },
            ..
        })
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), bytes);
}

#[compio::test]
async fn given_trimmed_local_files_when_recovering_should_load_only_the_live_tail() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    let recovered = fixture.recover_tiered().await.unwrap();
    assert_eq!(
        layout(&recovered),
        [
            (3, 5, SegmentLocation::Local),
            (6, 8, SegmentLocation::Local)
        ]
    );
    assert!(!Path::new(&fixture.messages_path(0)).exists());
    assert!(!Path::new(&fixture.index_path(0)).exists());
}

#[compio::test]
async fn given_a_partial_trim_unlink_when_recovering_should_load_the_checkpointed_tail() {
    for checkpointed in [false, true] {
        let fixture = fixture();
        fixture
            .write_chain(&[
                ChainRecord::Sealed(fixture.record(0)),
                ChainRecord::Sealed(fixture.record(1)),
                ChainRecord::TrimPoint(5),
            ])
            .await;
        fixture.unlink_log(3);
        fs::write(fixture.anchor_path(3), []).unwrap();
        fs::remove_file(fixture.index_path(0)).unwrap();
        let checkpoint = checkpointed.then_some(SegmentPosition {
            start_offset: 6,
            length: fixture.logs[2].len() as u64,
            next_offset: 9,
            first_timestamp: FIXTURE_TIMESTAMP,
        });
        let recovered = load_tiered_segments(
            &fixture.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            PREFIX.created_revision,
            IggyByteSize::from(SEGMENT_MAX_SIZE),
            false,
            &PartitionStats::default(),
            checkpoint,
        )
        .await
        .unwrap();
        assert_eq!(layout(&recovered), [(6, 8, SegmentLocation::Local)]);
        assert!(!Path::new(&fixture.messages_path(0)).exists());
        assert!(!Path::new(&fixture.index_path(3)).exists());
        assert!(!Path::new(&fixture.anchor_path(3)).exists());
        assert!(!Path::new(&format!("{}{STAGING_SUFFIX}", fixture.index_path(0))).exists());
    }
}

#[compio::test]
async fn given_a_gap_above_the_trim_point_when_recovering_should_refuse_without_unlinking() {
    for checkpointed in [false, true] {
        let fixture = fixture();
        fixture.write_chain(&[ChainRecord::TrimPoint(2)]).await;
        fixture.unlink_log(3);
        let checkpoint = checkpointed.then_some(SegmentPosition {
            start_offset: 6,
            length: fixture.logs[2].len() as u64,
            next_offset: 9,
            first_timestamp: FIXTURE_TIMESTAMP,
        });
        assert!(matches!(
            fixture.tiered_refusal_with_checkpoint(checkpoint).await,
            PartitionRecoveryRefusal::FrontAboveTrimPoint {
                first_start: 6,
                trim_point: 2
            }
        ));
        assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    }
}

#[compio::test]
async fn given_a_segment_overlapping_the_trim_point_when_recovering_should_leave_it_in_place() {
    let fixture = fixture();
    fixture.write_chain(&[ChainRecord::TrimPoint(1)]).await;

    assert!(matches!(
        fixture.inspect_tiered().await,
        Err(SegmentInspectionError::Recovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
                    start_offset: 0,
                    trim_point: 1
                },
                ..
            }
        ))
    ));
    assert!(matches!(
        fixture.tiered_refusal().await,
        PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
            start_offset: 0,
            trim_point: 1
        }
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
}

#[compio::test]
async fn given_a_foreign_trim_record_when_recovering_should_refuse_before_unlinking() {
    let fixture = fixture();
    let foreign = ObjectPrefix {
        created_revision: PREFIX.created_revision + 1,
        ..PREFIX
    };
    fixture
        .write_chain_for(&foreign, &[ChainRecord::TrimPoint(2)])
        .await;
    let anchor = fixture.anchor_path(0);
    fs::write(&anchor, []).unwrap();

    assert!(matches!(
        fixture.tiered_refusal().await,
        PartitionRecoveryRefusal::ForeignChain { recorded } if recorded == foreign
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert!(Path::new(&fixture.index_path(0)).exists());
    assert!(Path::new(&anchor).exists());
}

#[compio::test]
async fn given_a_position_only_tiered_load_when_applying_a_trim_should_check_its_incarnation() {
    let fixture = fixture();
    fixture.write_chain(&[ChainRecord::TrimPoint(2)]).await;
    let storage = WalStorage::new(fixture.config.disk_io);
    let stats = PartitionStats::default();
    let recover = || {
        load_segments(
            &fixture.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            fixture.config.segment_size,
            false,
            &stats,
            None,
            RecoverySource {
                storage: &storage,
                files: SegmentFiles::TieredLogs,
            },
        )
    };
    assert!(matches!(
        recover().await,
        Err(PartitionRecoveryError::Refused {
            reason: PartitionRecoveryRefusal::TrimWithoutIncarnation { trim_point: 2 },
            ..
        })
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    crate::write_created_revision(&fixture.directory, PREFIX.created_revision + 1)
        .await
        .unwrap();
    assert!(matches!(
        recover().await,
        Err(PartitionRecoveryError::Refused {
            reason: PartitionRecoveryRefusal::ForeignChain { recorded: PREFIX },
            ..
        })
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    crate::write_created_revision(&fixture.directory, PREFIX.created_revision)
        .await
        .unwrap();
    assert_eq!(recover().await.unwrap().first_start, Some(3));
    assert!(!Path::new(&fixture.messages_path(0)).exists());
}

#[compio::test]
async fn given_a_live_chain_record_for_a_trimmed_file_when_recovering_should_refuse() {
    for remote in [false, true] {
        let fixture = fixture();
        let conflicting = SegmentRecord {
            end_offset: 4,
            ..fixture.record(0)
        };
        let record = if remote {
            ChainRecord::Remote(conflicting)
        } else {
            ChainRecord::Sealed(conflicting)
        };
        fixture
            .write_chain(&[record, ChainRecord::TrimPoint(2)])
            .await;

        assert!(matches!(
            fixture.tiered_refusal().await,
            PartitionRecoveryRefusal::ChainSegmentCrossesTrimPoint {
                start_offset: 0,
                end_offset: 4,
                trim_point: 2
            }
        ));
        assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
        assert!(Path::new(&fixture.index_path(0)).exists());
    }
}

#[compio::test]
async fn given_an_interior_live_gap_after_trim_when_recovering_should_refuse_without_unlinking() {
    let fixture = fixture_at(&[0, 3, 9]);
    fixture.write_chain(&[ChainRecord::TrimPoint(2)]).await;

    assert!(matches!(
        fixture.tiered_refusal().await,
        PartitionRecoveryRefusal::Hole {
            previous_start: 3,
            previous_end: 5,
            next_start: 9,
            ..
        }
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
}

#[compio::test]
async fn given_only_trimmed_files_when_recovering_should_require_any_live_segment_named_by_the_chain()
 {
    for has_live_record in [false, true] {
        let fixture = fixture();
        fixture.unlink_log(3);
        fixture.unlink_log(6);
        let mut records = vec![ChainRecord::TrimPoint(2)];
        if has_live_record {
            records.push(ChainRecord::Sealed(fixture.record(1)));
        }
        fixture.write_chain(&records).await;

        if has_live_record {
            assert!(matches!(
                fixture.tiered_refusal().await,
                PartitionRecoveryRefusal::MissingUntrimmedSegment {
                    start_offset: 3,
                    trim_point: 2
                }
            ));
            assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
        } else {
            let recovered = fixture.recover_tiered().await.unwrap();
            assert!(recovered.segments.is_empty());
            assert!(!Path::new(&fixture.messages_path(0)).exists());
        }
    }
}

#[compio::test]
async fn given_trimmed_residue_and_uncheckpointed_segments_when_recovering_should_leave_them_for_wal_replay()
 {
    for missing_logs in [false, true] {
        let fixture = fixture();
        fixture
            .write_chain(&[
                ChainRecord::Sealed(fixture.record(0)),
                ChainRecord::Sealed(fixture.record(1)),
                ChainRecord::Sealed(fixture.record(2)),
                ChainRecord::TrimPoint(2),
            ])
            .await;
        if missing_logs {
            fixture.unlink_log(3);
            fixture.unlink_log(6);
        }
        let checkpoint = SegmentPosition {
            start_offset: 0,
            length: fixture.logs[0].len() as u64,
            next_offset: 3,
            first_timestamp: FIXTURE_TIMESTAMP,
        };

        let recovered = fixture
            .recover_tiered_with_checkpoint(Some(checkpoint))
            .await
            .unwrap();

        assert!(recovered.segments.is_empty());
        assert!(!Path::new(&fixture.messages_path(0)).exists());
        assert!(!Path::new(&fixture.index_path(0)).exists());
        for slot in [1, 2] {
            let start_offset = fixture.start(slot);
            if missing_logs {
                assert!(!Path::new(&fixture.messages_path(start_offset)).exists());
            } else {
                assert_eq!(
                    fs::read(fixture.messages_path(start_offset)).unwrap(),
                    fixture.logs[slot]
                );
                assert_eq!(
                    fs::read(fixture.index_path(start_offset)).unwrap(),
                    index_entry(start_offset, 0)
                );
            }
            assert!(
                !Path::new(&format!(
                    "{}{STAGING_SUFFIX}",
                    fixture.index_path(start_offset)
                ))
                .exists()
            );
        }
    }
}

#[compio::test]
async fn given_uncheckpointed_seal_bounds_overlapping_trim_when_recovering_should_verify_the_local_files()
 {
    let fixture = fixture_at(&[0, 3]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Sealed(SegmentRecord {
                end_offset: 8,
                ..fixture.record(1)
            }),
            ChainRecord::TrimPoint(5),
        ])
        .await;
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: fixture.logs[0].len() as u64,
        next_offset: 3,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    let recovered = fixture
        .recover_tiered_with_checkpoint(Some(checkpoint))
        .await
        .unwrap();

    assert!(recovered.segments.is_empty());
    for start_offset in [0, 3] {
        assert!(!Path::new(&fixture.messages_path(start_offset)).exists());
        assert!(!Path::new(&fixture.index_path(start_offset)).exists());
    }
}

#[compio::test]
async fn given_an_uncheckpointed_log_overlapping_trim_when_recovering_should_refuse_without_unlinking()
 {
    let fixture = fixture_at(&[0, 3]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::TrimPoint(3),
        ])
        .await;
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: fixture.logs[0].len() as u64,
        next_offset: 3,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    assert!(matches!(
        fixture
            .tiered_refusal_with_checkpoint(Some(checkpoint))
            .await,
        PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
            start_offset: 3,
            trim_point: 3
        }
    ));
    for slot in [0, 1] {
        assert_eq!(
            fs::read(fixture.messages_path(fixture.start(slot))).unwrap(),
            fixture.logs[slot]
        );
        assert!(Path::new(&fixture.index_path(fixture.start(slot))).exists());
    }
}

#[compio::test]
async fn given_missing_segments_inside_the_checkpoint_boundary_when_recovering_should_refuse_without_unlinking()
 {
    for (start_offset, next_offset, slot) in [(3, 3, 1), (6, 9, 2)] {
        let fixture = fixture();
        fixture.unlink_log(3);
        fixture.unlink_log(6);
        fixture
            .write_chain(&[
                ChainRecord::Sealed(fixture.record(0)),
                ChainRecord::Sealed(fixture.record(1)),
                ChainRecord::Sealed(fixture.record(2)),
                ChainRecord::TrimPoint(2),
            ])
            .await;
        let checkpoint = SegmentPosition {
            start_offset,
            length: if start_offset == next_offset {
                0
            } else {
                fixture.logs[slot].len() as u64
            },
            next_offset,
            first_timestamp: FIXTURE_TIMESTAMP,
        };

        assert!(matches!(
            fixture
                .tiered_refusal_with_checkpoint(Some(checkpoint))
                .await,
            PartitionRecoveryRefusal::MissingUntrimmedSegment {
                start_offset: 3,
                trim_point: 2
            }
        ));
        assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
        assert!(Path::new(&fixture.index_path(0)).exists());
    }
}

#[compio::test]
async fn given_a_later_checkpointed_log_is_missing_when_recovering_should_preserve_trimmed_files() {
    let fixture = fixture_at(&[0, 3, 6, 9]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::Sealed(fixture.record(2)),
            ChainRecord::Sealed(fixture.record(3)),
            ChainRecord::TrimPoint(5),
        ])
        .await;
    fixture.unlink_log(3);
    fixture.unlink_log(9);
    let checkpoint = SegmentPosition {
        start_offset: 9,
        length: fixture.logs[3].len() as u64,
        next_offset: 12,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    let result = fixture
        .recover_tiered_with_checkpoint(Some(checkpoint))
        .await;

    assert!(
        matches!(
            result,
            Err(PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::MissingUntrimmedSegment {
                    start_offset: 9,
                    trim_point: 5,
                },
                ..
            })
        ),
        "recovery must refuse the missing later log (retired log still present: {})",
        Path::new(&fixture.messages_path(0)).exists()
    );
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert_eq!(fs::read(fixture.index_path(0)).unwrap(), index_entry(0, 0));
}

#[compio::test]
async fn given_an_unsealed_checkpoint_log_is_missing_when_recovering_should_preserve_trimmed_files()
{
    let fixture = fixture_at(&[0, 6, 9]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::TrimPoint(5),
        ])
        .await;
    fixture.unlink_log(9);
    let checkpoint = SegmentPosition {
        start_offset: 9,
        length: fixture.logs[2].len() as u64,
        next_offset: 12,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    let result = fixture
        .recover_tiered_with_checkpoint(Some(checkpoint))
        .await;

    assert!(
        matches!(
            result,
            Err(PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::MissingUntrimmedSegment {
                    start_offset: 9,
                    trim_point: 5,
                },
                ..
            })
        ),
        "recovery must refuse the missing cursor log (retired log still present: {})",
        Path::new(&fixture.messages_path(0)).exists()
    );
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
}

#[compio::test]
async fn given_a_remote_record_crosses_the_trim_when_recovering_should_preserve_trimmed_files() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Remote(fixture.record(1)),
            ChainRecord::TrimPoint(3),
        ])
        .await;
    fixture.unlink_log(3);
    let checkpoint = SegmentPosition {
        start_offset: 6,
        length: fixture.logs[2].len() as u64,
        next_offset: 9,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    let result = fixture
        .recover_tiered_with_checkpoint(Some(checkpoint))
        .await;

    assert!(
        matches!(
            result,
            Err(PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::ChainSegmentCrossesTrimPoint {
                    start_offset: 3,
                    end_offset: 5,
                    trim_point: 3,
                },
                ..
            })
        ),
        "recovery must reject the remote overlap (retired log still present: {})",
        Path::new(&fixture.messages_path(0)).exists()
    );
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert_eq!(fs::read(fixture.index_path(0)).unwrap(), index_entry(0, 0));
}

#[compio::test]
async fn given_a_short_live_log_after_trim_when_recovering_should_preserve_trimmed_files() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::Sealed(fixture.record(2)),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    fs::write(fixture.messages_path(6), encoded_batch(6, 1)).unwrap();

    assert!(matches!(
        fixture.tiered_refusal().await,
        PartitionRecoveryRefusal::UntrimmedSegmentTooShort {
            start_offset: 6,
            expected_end: 8,
        }
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
}

#[compio::test]
async fn given_a_checkpoint_prefix_ends_too_late_when_recovering_should_preserve_trimmed_files() {
    let fixture = fixture_at(&[0, 6]);
    fixture.write_chain(&[ChainRecord::TrimPoint(5)]).await;
    let checkpoint = SegmentPosition {
        start_offset: 6,
        length: fixture.logs[1].len() as u64,
        next_offset: 7,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    assert!(matches!(
        fixture.refuse_before_trim_cleanup(checkpoint).await,
        PartitionRecoveryRefusal::CheckpointOffsetMismatch {
            start_offset: 6,
            end_offset: 8,
            next_offset: 7,
        }
    ));
}

#[compio::test]
async fn given_a_trimmed_checkpoint_prefix_has_the_wrong_end_when_recovering_should_keep_it() {
    let fixture = fixture_at(&[0]);
    fixture.write_chain(&[ChainRecord::TrimPoint(2)]).await;
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: fixture.logs[0].len() as u64,
        next_offset: 1,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    let reason = fixture.refuse_before_trim_cleanup(checkpoint).await;
    assert!(matches!(
        reason,
        PartitionRecoveryRefusal::CheckpointOffsetMismatch { .. }
    ));
}

#[compio::test]
async fn given_a_partial_checkpoint_in_a_trimmed_file_when_recovering_should_verify_the_remainder()
{
    let prefix = encoded_batch(0, 1);
    let log = [prefix.as_slice(), &encoded_batch(1, 2)].concat();
    for trim_point in [1, 2] {
        let fixture = fixture_at(&[0]);
        fixture
            .write_chain(&[ChainRecord::TrimPoint(trim_point)])
            .await;
        fs::write(fixture.messages_path(0), &log).unwrap();
        let checkpoint = SegmentPosition {
            start_offset: 0,
            length: prefix.len() as u64,
            next_offset: 1,
            first_timestamp: FIXTURE_TIMESTAMP,
        };
        let result = fixture
            .recover_tiered_with_checkpoint(Some(checkpoint))
            .await;

        if trim_point == 2 {
            assert!(result.unwrap().segments.is_empty());
            assert!(!Path::new(&fixture.messages_path(0)).exists());
        } else {
            assert!(matches!(
                result,
                Err(PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint { .. },
                    ..
                })
            ));
            assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), log);
        }
    }
}

#[compio::test]
async fn given_a_local_log_extends_past_its_seal_when_recovering_should_preserve_trimmed_files() {
    let fixture = fixture_at(&[0, 6, 12]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::TrimPoint(5),
        ])
        .await;
    fs::write(fixture.messages_path(6), encoded_batch(6, 6)).unwrap();
    let checkpoint = SegmentPosition {
        start_offset: 12,
        length: fixture.logs[2].len() as u64,
        next_offset: 15,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    assert!(matches!(
        fixture.refuse_before_trim_cleanup(checkpoint).await,
        PartitionRecoveryRefusal::UntrimmedSegmentTooLong {
            start_offset: 6,
            end_offset: 11,
            expected_end: 8,
        }
    ));
}

#[compio::test]
async fn given_only_a_remote_prefix_is_checkpointed_when_recovering_should_preserve_trimmed_files()
{
    let fixture = fixture_at(&[0, 3, 9]);
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(1)),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    fixture.unlink_log(3);
    let checkpoint = SegmentPosition {
        start_offset: 6,
        next_offset: 6,
        ..Default::default()
    };

    assert!(matches!(
        fixture.refuse_before_trim_cleanup(checkpoint).await,
        PartitionRecoveryRefusal::TieredOutsidePrefix {
            tiered_start: 3,
            local_start: None,
        }
    ));
    assert_eq!(fs::read(fixture.messages_path(9)).unwrap(), fixture.logs[2]);
}

#[compio::test]
async fn given_a_local_empty_checkpoint_after_a_remote_prefix_when_recovering_should_keep_the_tail()
{
    let fixture = fixture_at(&[0, 3, 6, 9]);
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(1)),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    fixture.unlink_log(3);
    let checkpoint = SegmentPosition {
        start_offset: 6,
        next_offset: 6,
        ..Default::default()
    };

    let recovered = fixture
        .recover_tiered_with_checkpoint(Some(checkpoint))
        .await
        .unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (3, 5, SegmentLocation::Remote),
            (6, 6, SegmentLocation::Local)
        ]
    );
    let tail = &recovered.segments[1].segment;
    assert!(!tail.sealed);
    assert_eq!(tail.size, IggyByteSize::default());
    assert_eq!(fs::read(fixture.messages_path(6)).unwrap(), fixture.logs[2]);
    assert_eq!(fs::read(fixture.messages_path(9)).unwrap(), fixture.logs[3]);
    assert!(!Path::new(&fixture.messages_path(0)).exists());
    assert!(Path::new(&fixture.index_path(3)).exists());
}

#[compio::test]
async fn given_a_seal_beyond_the_cursor_when_recovering_should_accept_the_checkpointed_prefix() {
    for trimmed in [false, true] {
        let prefix = encoded_batch(3, 1);
        let mut fixture = fixture_at(&[0, 3, 6]);
        fixture.logs[1] = [prefix.as_slice(), &encoded_batch(4, 2)].concat();
        fs::write(fixture.messages_path(3), &fixture.logs[1]).unwrap();
        let mut records = vec![
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Sealed(fixture.record(1)),
            ChainRecord::Sealed(fixture.record(2)),
        ];
        if trimmed {
            records.push(ChainRecord::TrimPoint(2));
        }
        fixture.write_chain(&records).await;
        fixture.unlink_log(6);

        for (length, next_offset) in [(0, 3), (prefix.len() as u64, 4)] {
            let checkpoint = SegmentPosition {
                start_offset: 3,
                length,
                next_offset,
                first_timestamp: FIXTURE_TIMESTAMP,
            };
            let recovered = fixture
                .recover_tiered_with_checkpoint(Some(checkpoint))
                .await
                .unwrap();
            let expected = [
                (0, 2, SegmentLocation::Local),
                (3, 3, SegmentLocation::Local),
            ];
            assert_eq!(layout(&recovered), &expected[usize::from(trimmed)..]);
            let tail = &recovered.segments.last().unwrap().segment;
            assert_eq!(tail.size.as_bytes_u64(), length);
            assert!(!tail.sealed);
            assert_eq!(fs::read(fixture.messages_path(3)).unwrap(), fixture.logs[1]);
            assert_eq!(Path::new(&fixture.messages_path(0)).exists(), !trimmed);
        }
    }
}

#[compio::test]
async fn given_a_checkpoint_segment_record_overlapping_trim_when_recovering_should_refuse_without_unlinking()
 {
    let fixture = fixture_at(&[0]);
    fixture
        .write_chain(&[
            ChainRecord::Sealed(SegmentRecord {
                end_offset: 4,
                ..fixture.record(0)
            }),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    let checkpoint = SegmentPosition {
        start_offset: 0,
        length: fixture.logs[0].len() as u64,
        next_offset: 3,
        first_timestamp: FIXTURE_TIMESTAMP,
    };

    assert!(matches!(
        fixture
            .tiered_refusal_with_checkpoint(Some(checkpoint))
            .await,
        PartitionRecoveryRefusal::ChainSegmentCrossesTrimPoint {
            start_offset: 0,
            end_offset: 4,
            trim_point: 2
        }
    ));
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert!(Path::new(&fixture.index_path(0)).exists());
}

#[compio::test]
async fn given_trimmed_residue_before_a_remote_segment_when_recovering_should_keep_the_remote_prefix()
 {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::TrimPoint(2),
            ChainRecord::Remote(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(3);

    let inspection = fixture.inspect_tiered().await.unwrap();
    assert_eq!(inspection.first_start, Some(3));
    assert_eq!(inspection.next_offset, Some(9));
    assert_eq!(inspection.remote_segments, [fixture.record(1)]);
    assert_eq!(
        inspection.repairs,
        [SegmentRepair::TrimResidue { start_offset: 0 }]
    );
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
    assert!(Path::new(&fixture.index_path(3)).exists());

    let recovered = fixture.recover_tiered().await.unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (3, 5, SegmentLocation::Remote),
            (6, 8, SegmentLocation::Local)
        ]
    );
    assert!(!Path::new(&fixture.messages_path(0)).exists());
    assert!(Path::new(&fixture.index_path(3)).exists());
}

fn fixture_at(starts: &[u64]) -> Fixture {
    let root = tempdir().unwrap();
    let config = test_config(&root);
    let directory = prepare_partition_dir(&config);
    let logs = starts
        .iter()
        .map(|start| {
            let log = encoded_batch(*start, usize::try_from(MESSAGES_PER_SEGMENT).unwrap());
            write_segment(&config, *start, &log, &index_entry(*start, 0));
            log
        })
        .collect();
    Fixture {
        _root: root,
        config,
        directory,
        starts: starts.to_vec(),
        logs,
    }
}

impl Fixture {
    fn wal_directory(&self) -> PathBuf {
        Path::new(&self.directory).join(format!("prepares-{}", PREFIX.created_revision))
    }

    async fn checkpoint_wal_at(&self, slot: usize) {
        let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
        let mut wal = PartitionPrepareJournal::open(
            &self.wal_directory(),
            namespace.inner(),
            PREFIX.created_revision,
        )
        .await
        .unwrap();
        let segment = self.record(slot);
        wal.enable_segment_storage(
            SegmentPosition {
                start_offset: segment.start_offset,
                length: segment.size,
                next_offset: segment.end_offset + 1,
                first_timestamp: 0,
            },
            self.config.segment_size.as_bytes_u64(),
            None,
        )
        .await
        .unwrap();
    }

    fn runtime(&self, tiered_storage: bool) -> TopicRuntimeOptions {
        TopicRuntimeOptions {
            tiered_storage,
            durability: iggy_common::Durability::Replicated,
            segment_size: Some(self.config.segment_size),
            ..Default::default()
        }
    }

    async fn open_wal<S: DurableStorage + Clone>(
        &self,
        namespace: IggyNamespace,
        storage: S,
    ) -> (
        WalRecoveryEvidence,
        Rc<PartitionPersistence<S>>,
        Vec<Message<PrepareHeader>>,
    ) {
        let evidence = WalRecoveryEvidence::read(
            &self.directory,
            namespace,
            PREFIX.created_revision,
            0,
            self.config.disk_io,
        )
        .await
        .unwrap();
        let (wal, prepares) = PartitionPersistence::open_with_recovery_chain(
            &self.wal_directory(),
            namespace.inner(),
            PREFIX.created_revision,
            storage,
            PARTITION_WAL_BYTES_MAX,
            false,
            Some(&evidence),
        )
        .await
        .unwrap();
        (evidence, wal, prepares)
    }

    async fn reopen_wal(
        &self,
        tiered_storage: bool,
    ) -> Result<RecoveredLog, PartitionRecoveryError> {
        let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
        let (evidence, mut wal, prepares) = self
            .open_wal(namespace, crate::WalStorage::new(self.config.disk_io))
            .await;
        Box::pin(load_wal_segments(
            &self.config,
            namespace,
            self.runtime(tiered_storage),
            &PartitionStats::default(),
            Rc::get_mut(&mut wal).unwrap(),
            evidence,
            Some(&prepares),
        ))
        .await
    }

    async fn inspect_wal(
        &self,
        tiered_storage: bool,
    ) -> Result<SegmentInspection, SegmentInspectionError> {
        self.inspect_wal_with_replicas(tiered_storage, 3).await
    }

    async fn inspect_wal_with_replicas(
        &self,
        tiered_storage: bool,
        replicas: u8,
    ) -> Result<SegmentInspection, SegmentInspectionError> {
        let namespace = IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID);
        let storage = ReadOnlyStorage::new(Path::new(&self.directory)).unwrap();
        let (evidence, mut wal, prepares) = self.open_wal(namespace, storage.clone()).await;
        Box::pin(inspect_wal_segments(
            &self.config,
            namespace,
            &self.directory,
            self.runtime(tiered_storage),
            &storage,
            Rc::get_mut(&mut wal).unwrap(),
            evidence,
            (replicas > 1).then_some(prepares.as_slice()),
            None,
        ))
        .await
    }

    async fn inspect_tiered(&self) -> Result<SegmentInspection, SegmentInspectionError> {
        let storage = ReadOnlyStorage::new(Path::new(&self.directory)).unwrap();
        inspect_segments(
            &self.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            &self.directory,
            false,
            None,
            SegmentFiles::TieredLogs,
            &storage,
        )
        .await
    }

    async fn refuse_before_trim_cleanup(
        &self,
        checkpoint: SegmentPosition,
    ) -> PartitionRecoveryRefusal {
        let reason = self.tiered_refusal_with_checkpoint(Some(checkpoint)).await;
        assert_eq!(fs::read(self.messages_path(0)).unwrap(), self.logs[0]);
        assert_eq!(fs::read(self.index_path(0)).unwrap(), index_entry(0, 0));
        reason
    }

    fn record(&self, slot: usize) -> SegmentRecord {
        let start_offset = self.start(slot);
        SegmentRecord {
            start_offset,
            end_offset: start_offset + MESSAGES_PER_SEGMENT - 1,
            start_timestamp: FIXTURE_TIMESTAMP,
            end_timestamp: FIXTURE_TIMESTAMP,
            max_timestamp: FIXTURE_TIMESTAMP,
            size: self.logs[slot].len() as u64,
            incarnation: PREFIX.created_revision,
            hash: *blake3::hash(&self.logs[slot]).as_bytes(),
            crc32c: crc32c::crc32c(&self.logs[slot]),
            source: HashSource::CommitPath,
            starts_after_gap: false,
        }
    }

    fn start(&self, slot: usize) -> u64 {
        self.starts[slot]
    }

    async fn write_chain(&self, records: &[ChainRecord]) {
        self.write_chain_for(&PREFIX, records).await;
    }

    async fn write_chain_for(&self, prefix: &ObjectPrefix, records: &[ChainRecord]) {
        create_chain(&self.directory, prefix).await.unwrap();
        let path = chain_path(&self.directory);
        for (index, record) in records.iter().enumerate() {
            append_record(&path, (HEADER_SIZE + index * RECORD_SIZE) as u64, record)
                .await
                .unwrap();
        }
    }

    fn messages_path(&self, start_offset: u64) -> String {
        self.config
            .get_messages_path(STREAM_ID, TOPIC_ID, PARTITION_ID, start_offset)
    }

    fn index_path(&self, start_offset: u64) -> String {
        self.config
            .get_index_path(STREAM_ID, TOPIC_ID, PARTITION_ID, start_offset)
    }

    /// The unlink an eviction job makes after its record is durable.
    fn unlink_log(&self, start_offset: u64) {
        fs::remove_file(self.messages_path(start_offset)).unwrap();
    }

    async fn recover(
        &self,
        checkpoint: Option<SegmentPosition>,
        stats: &PartitionStats,
    ) -> Result<RecoveredLog, PartitionRecoveryError> {
        load_persisted_segments_with_checkpoint(
            &self.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            IggyByteSize::from(SEGMENT_MAX_SIZE),
            false,
            stats,
            checkpoint,
        )
        .await
    }

    /// [`Self::recover`] for a partition of a tiered topic.
    async fn recover_tiered(&self) -> Result<RecoveredLog, PartitionRecoveryError> {
        self.recover_tiered_with_checkpoint(None).await
    }

    async fn recover_tiered_with_checkpoint(
        &self,
        checkpoint: Option<SegmentPosition>,
    ) -> Result<RecoveredLog, PartitionRecoveryError> {
        load_tiered_segments(
            &self.config,
            IggyNamespace::new(STREAM_ID, TOPIC_ID, PARTITION_ID),
            PREFIX.created_revision,
            IggyByteSize::from(SEGMENT_MAX_SIZE),
            false,
            &PartitionStats::default(),
            checkpoint,
        )
        .await
    }

    fn anchor_path(&self, start_offset: u64) -> String {
        anchor_path(&self.directory, start_offset)
    }

    async fn tiered_refusal(&self) -> PartitionRecoveryRefusal {
        self.tiered_refusal_with_checkpoint(None).await
    }

    async fn tiered_refusal_with_checkpoint(
        &self,
        checkpoint: Option<SegmentPosition>,
    ) -> PartitionRecoveryRefusal {
        match self.recover_tiered_with_checkpoint(checkpoint).await {
            Err(PartitionRecoveryError::Refused { reason, .. }) => reason,
            Err(error) => panic!("expected a refusal, got {error}"),
            Ok(_) => panic!("expected a refusal, the chain was accepted"),
        }
    }

    async fn refusal(&self, checkpoint: Option<SegmentPosition>) -> PartitionRecoveryRefusal {
        match self.recover(checkpoint, &PartitionStats::default()).await {
            Err(PartitionRecoveryError::Refused { reason, .. }) => reason,
            Err(error) => panic!("expected a refusal, got {error}"),
            Ok(_) => panic!("expected a refusal, the chain was accepted"),
        }
    }
}

/// What a sole copy with no floor, no truncation and no stored consumer
/// offset knows of its front.
fn singleton_front(inspected: &SegmentInspection) -> LocalFront<'_> {
    LocalFront {
        front: inspected.first_start,
        floor: None,
        watermark: None,
        consumer_barrier: ConsumerBarrier::None,
        stems_without_log: &inspected.stems_without_log,
        replica_count: 1,
        front_gap_start: inspected.first_gap_start,
    }
}

fn layout(recovered: &RecoveredLog) -> Vec<(u64, u64, SegmentLocation)> {
    recovered
        .segments
        .iter()
        .map(|recovered| {
            (
                recovered.segment.start_offset,
                recovered.segment.end_offset,
                recovered.segment.location,
            )
        })
        .collect()
}

/// A crash after the unlink, before the owner saw the eviction finish.
#[compio::test]
async fn given_a_remote_record_and_no_log_when_recovering_should_keep_the_segment_tiered() {
    let fixture = fixture();
    let record = fixture.record(0);
    fixture
        .write_chain(&[ChainRecord::Sealed(record), ChainRecord::Remote(record)])
        .await;
    fixture.unlink_log(0);
    let stats = PartitionStats::default();

    let recovered = fixture.recover(None, &stats).await.unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (0, 2, SegmentLocation::Remote),
            (3, 5, SegmentLocation::Local),
            (6, 8, SegmentLocation::Local),
        ]
    );
    let tiered = &recovered.segments[0];
    assert!(tiered.segment.sealed);
    assert_eq!(tiered.segment.size.as_bytes_u64(), record.size);
    assert_eq!(tiered.segment.max_timestamp, record.max_timestamp);
    assert!(tiered.storage.messages_reader.is_none());
    assert_eq!(
        tiered.storage.segment_and_index_paths().1,
        Some(fixture.index_path(0))
    );
    assert!(
        Path::new(&fixture.index_path(0)).exists(),
        "boot keeps the index of a segment whose log left the disk"
    );
    let total: u64 = fixture.logs.iter().map(|log| log.len() as u64).sum();
    assert_eq!(stats.size_bytes_inconsistent(), total);
    assert_eq!(stats.segments_count_inconsistent(), 3);
    assert_eq!(stats.messages_count_inconsistent(), 9);
    assert_eq!(recovered.chain.unwrap().records.len(), 2);
}

/// A crash between the record's fsync and the unlink leaves a local segment,
/// whose eviction resumes from the record.
#[compio::test]
async fn given_a_remote_record_beside_its_log_when_recovering_should_keep_the_segment_local() {
    let fixture = fixture();
    let record = fixture.record(0);
    fixture
        .write_chain(&[ChainRecord::Sealed(record), ChainRecord::Remote(record)])
        .await;

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(
        recovered.segments[0].segment.location,
        SegmentLocation::Local
    );
    assert!(recovered.segments[0].storage.messages_reader.is_some());
    assert_eq!(
        recovered.chain.unwrap().live_segments().get(&0),
        Some(&ChainRecord::Remote(record))
    );
    assert_eq!(fs::read(fixture.messages_path(0)).unwrap(), fixture.logs[0]);
}

/// A crash mid-append tears the record before the unlink ever ran.
#[compio::test]
async fn given_a_torn_last_record_when_recovering_should_truncate_it_and_keep_the_log() {
    let fixture = fixture();
    let record = fixture.record(0);
    fixture.write_chain(&[ChainRecord::Sealed(record)]).await;
    let path = chain_path(&fixture.directory);
    let mut torn = fs::read(&path).unwrap();
    torn.extend_from_slice(&ChainRecord::Remote(record).encode()[..RECORD_SIZE / 2]);
    fs::write(&path, &torn).unwrap();

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    let chain = recovered.chain.unwrap();
    assert!(!chain.torn_tail);
    assert_eq!(chain.records, [ChainRecord::Sealed(record)]);
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        (HEADER_SIZE + RECORD_SIZE) as u64
    );
    assert_eq!(
        recovered.segments[0].segment.location,
        SegmentLocation::Local
    );
}

#[compio::test]
async fn given_an_undecodable_record_or_header_when_recovering_should_refuse_before_any_sweep() {
    let fixture = fixture();
    let first = fixture.record(0);
    fixture
        .write_chain(&[
            ChainRecord::Remote(first),
            ChainRecord::Sealed(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(0);
    let path = chain_path(&fixture.directory);
    let pristine = fs::read(&path).unwrap();

    let mut damaged = pristine.clone();
    damaged[HEADER_SIZE + 9] ^= 1;
    fs::write(&path, &damaged).unwrap();
    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::ChainUnreadable { record: Some(0) }
    ));

    let mut damaged = pristine;
    damaged[1] ^= 1;
    fs::write(&path, &damaged).unwrap();
    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::ChainUnreadable { record: None }
    ));
    assert!(
        Path::new(&fixture.index_path(0)).exists(),
        "a refused chain leaves the tiered segment's index for the quarantine"
    );
}

#[compio::test]
async fn given_a_record_of_another_incarnation_when_recovering_should_refuse() {
    let fixture = fixture();
    let foreign = SegmentRecord {
        incarnation: PREFIX.created_revision + 1,
        ..fixture.record(0)
    };
    fixture.write_chain(&[ChainRecord::Sealed(foreign)]).await;

    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::ForeignChainRecord {
            start_offset: 0,
            incarnation: 6,
            created_revision: 5,
        }
    ));
}

#[compio::test]
async fn given_a_tiered_segment_outside_the_front_when_recovering_should_refuse() {
    let fixture = fixture();
    fixture
        .write_chain(&[ChainRecord::Remote(fixture.record(1))])
        .await;
    fixture.unlink_log(3);
    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::TieredOutsidePrefix {
            tiered_start: 3,
            local_start: Some(0),
        }
    ));

    let fixture = fixture_at(&STARTS[..1]);
    fixture
        .write_chain(&[ChainRecord::Remote(fixture.record(0))])
        .await;
    fixture.unlink_log(0);
    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::TieredOutsidePrefix {
            tiered_start: 0,
            local_start: None,
        }
    ));
}

#[compio::test]
async fn given_a_tiered_segment_reaching_the_checkpoint_segment_when_recovering_should_refuse() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(0)),
            ChainRecord::Remote(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(0);
    fixture.unlink_log(3);
    let checkpoint = SegmentPosition {
        start_offset: 3,
        length: fixture.logs[1].len() as u64,
        next_offset: 6,
        first_timestamp: 0,
    };

    assert!(matches!(
        fixture.refusal(Some(checkpoint)).await,
        PartitionRecoveryRefusal::TieredAtCheckpoint {
            tiered_start: 3,
            checkpoint_start: 3,
        }
    ));
}

/// Contiguity runs over record bounds, so a lost `.log` with no record is
/// still a hole behind a tiered front.
#[compio::test]
async fn given_a_missing_log_without_a_record_after_the_tiered_front_when_recovering_should_refuse_a_hole()
 {
    let fixture = fixture();
    fixture
        .write_chain(&[ChainRecord::Remote(fixture.record(0))])
        .await;
    fixture.unlink_log(0);
    fixture.unlink_log(3);

    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::Hole {
            previous_start: 0,
            previous_end: 2,
            next_start: 6,
            ..
        }
    ));
}

/// The boot re-anchor's gap stays admitted when the segments around it are
/// tiered, and the anchor of a tiered segment is kept like its index.
#[compio::test]
async fn given_an_anchored_gap_between_tiered_segments_when_recovering_should_admit_it() {
    let fixture = fixture_at(&[0, 10, 13]);
    write_anchor(
        &fixture.directory,
        SegmentAnchor {
            planted_start: 10,
            sealed_start: 0,
            sealed_end: 2,
        },
    )
    .await
    .unwrap();
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(0)),
            ChainRecord::Remote(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(0);
    fixture.unlink_log(10);

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (0, 2, SegmentLocation::Remote),
            (10, 12, SegmentLocation::Remote),
            (13, 15, SegmentLocation::Local),
        ]
    );
    assert!(Path::new(&anchor_path(&fixture.directory, 10)).exists());
}

/// A segment whose `.log` left the disk has no first batch to read, so its
/// record says that it starts after a gap.
#[compio::test]
async fn given_a_gap_before_a_tiered_segment_whose_record_starts_after_it_when_recovering_should_admit_it()
 {
    let fixture = fixture_at(&[0, 10, 13]);
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(0)),
            ChainRecord::Remote(SegmentRecord {
                starts_after_gap: true,
                ..fixture.record(1)
            }),
        ])
        .await;
    fixture.unlink_log(0);
    fixture.unlink_log(10);

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (0, 2, SegmentLocation::Remote),
            (10, 12, SegmentLocation::Remote),
            (13, 15, SegmentLocation::Local),
        ]
    );
    assert_eq!(
        recovered
            .segments
            .iter()
            .map(|recovered| recovered.segment.starts_after_gap)
            .collect::<Vec<_>>(),
        [false, true, false]
    );
}

#[compio::test]
async fn given_a_gap_before_a_tiered_segment_whose_record_does_not_start_after_it_when_recovering_should_refuse()
 {
    let fixture = fixture_at(&[0, 10, 13]);
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(0)),
            ChainRecord::Remote(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(0);
    fixture.unlink_log(10);

    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::Hole {
            previous_start: 0,
            previous_end: 2,
            next_start: 10,
            ..
        }
    ));
}

#[compio::test]
async fn given_a_front_above_the_trim_point_when_recovering_should_refuse() {
    let fixture = fixture();
    fixture.write_chain(&[ChainRecord::TrimPoint(1)]).await;
    fixture.unlink_log(0);
    fs::remove_file(fixture.index_path(0)).unwrap();

    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::FrontAboveTrimPoint {
            first_start: 3,
            trim_point: 1,
        }
    ));
}

/// Without a trim point the guard above has nothing to compare the front
/// with, but the chain still records the sealed segment that left the disk.
#[compio::test]
async fn given_a_sealed_record_below_the_first_local_segment_when_recovering_should_refuse() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Sealed(fixture.record(0)),
            ChainRecord::Sealed(fixture.record(1)),
        ])
        .await;
    fixture.unlink_log(0);
    fs::remove_file(fixture.index_path(0)).unwrap();

    assert!(matches!(
        fixture.refusal(None).await,
        PartitionRecoveryRefusal::MissingSealedSegment { start_offset: 0 }
    ));
}

/// Every log is gone, and the WAL checkpoint ends the last sealed segment,
/// so boot would plant the active segment at the offset after it. That is
/// the front the chain has to account for, by a trim point or by records.
#[compio::test]
async fn given_no_log_left_below_a_checkpoint_at_a_segment_end_when_recovering_should_judge_the_checkpoint_as_the_front()
 {
    let lose_every_log = |fixture: &Fixture| {
        for start in &fixture.starts {
            fixture.unlink_log(*start);
            fs::remove_file(fixture.index_path(*start)).unwrap();
        }
    };
    let checkpoint = |fixture: &Fixture| SegmentPosition {
        start_offset: fixture.start(1),
        length: fixture.logs[1].len() as u64,
        next_offset: fixture.start(2),
        first_timestamp: 0,
    };

    let sealed = fixture();
    sealed
        .write_chain(&[
            ChainRecord::Sealed(sealed.record(0)),
            ChainRecord::Sealed(sealed.record(1)),
        ])
        .await;
    lose_every_log(&sealed);
    assert!(matches!(
        sealed.refusal(Some(checkpoint(&sealed))).await,
        PartitionRecoveryRefusal::MissingSealedSegment { start_offset: 0 }
    ));

    // A cursor that names bytes of a segment the trim point does not cover
    // is refused for that segment first.
    let trimmed = fixture();
    trimmed.write_chain(&[ChainRecord::TrimPoint(2)]).await;
    lose_every_log(&trimmed);
    assert!(matches!(
        trimmed.refusal(Some(checkpoint(&trimmed))).await,
        PartitionRecoveryRefusal::MissingUntrimmedSegment {
            start_offset: 3,
            trim_point: 2,
        }
    ));

    // An empty cursor names no bytes, so the front boot plants is what the
    // trim point has to account for.
    let planted = fixture();
    planted.write_chain(&[ChainRecord::TrimPoint(2)]).await;
    lose_every_log(&planted);
    let empty_cursor = SegmentPosition {
        start_offset: planted.start(2),
        length: 0,
        next_offset: planted.start(2),
        first_timestamp: 0,
    };
    assert!(matches!(
        planted.refusal(Some(empty_cursor)).await,
        PartitionRecoveryRefusal::FrontAboveTrimPoint {
            first_start: 6,
            trim_point: 2,
        }
    ));

    // Retention through the checkpoint leaves the same disk, and the trim
    // point accounts for it.
    let retained = fixture();
    retained.write_chain(&[ChainRecord::TrimPoint(5)]).await;
    lose_every_log(&retained);
    let recovered = retained
        .recover(Some(checkpoint(&retained)), &PartitionStats::default())
        .await
        .unwrap();
    assert!(recovered.segments.is_empty());
    assert_eq!(recovered.front, Some(6));
}

/// Retention raises the trim point before it unlinks, so a record at or below
/// it describes a segment retention removed, not one to serve.
#[compio::test]
async fn given_records_the_trim_point_retired_when_recovering_should_drop_them() {
    let fixture = fixture();
    fixture
        .write_chain(&[
            ChainRecord::Remote(fixture.record(0)),
            ChainRecord::TrimPoint(2),
        ])
        .await;
    fixture.unlink_log(0);

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (3, 5, SegmentLocation::Local),
            (6, 8, SegmentLocation::Local)
        ]
    );
    assert!(
        !Path::new(&fixture.index_path(0)).exists(),
        "the index of a retired segment is swept like any orphan"
    );
}

/// A power loss can leave a sealed record that reaches past its segment, and
/// the chain then records the segment again, shorter. Retention through the
/// end of the shorter record retires the segment, and the longer record does
/// not come back to stand below the front.
#[compio::test]
async fn given_a_shorter_record_that_replaced_a_retired_segment_when_recovering_should_drop_both() {
    let fixture = fixture();
    let shorter = fixture.record(0);
    let longer = SegmentRecord {
        end_offset: shorter.end_offset + 2,
        ..shorter
    };
    fixture
        .write_chain(&[
            ChainRecord::Sealed(longer),
            ChainRecord::Sealed(shorter),
            ChainRecord::TrimPoint(shorter.end_offset),
        ])
        .await;
    fixture.unlink_log(0);
    fs::remove_file(fixture.index_path(0)).unwrap();

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(
        layout(&recovered),
        [
            (3, 5, SegmentLocation::Local),
            (6, 8, SegmentLocation::Local)
        ]
    );
}

/// A partition that follows another cluster's log keeps no `.log` and no
/// chain, and its polls fetch the `.index` of the peer's segments under
/// names of one offset or of both. A manifest applied after the start lists
/// the segments again, so what an earlier run fetched is scratch.
#[compio::test]
async fn given_fetched_indexes_named_by_one_offset_and_by_both_when_recovering_should_sweep_them() {
    let fixture = fixture_at(&[]);
    let fetched = [index_file_name(0, None), index_file_name(0, Some(9))]
        .map(|name| format!("{}/{name}", fixture.directory));
    for path in &fetched {
        fs::write(path, index_entry(0, 0)).unwrap();
    }

    fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    for path in &fetched {
        assert!(!Path::new(path).exists(), "{path}");
    }
}

/// The front of a tiered partition left the disk, and its chain went with
/// it. The `.index` and `.anchor` of the evicted segments are all that says
/// so, and they must survive the boot that finds no chain.
#[compio::test]
async fn given_a_tiered_partition_without_a_chain_when_recovering_should_keep_the_files_below_the_first_log()
 {
    let fixture = fixture_at(&[0, 3, 6, 9]);
    write_anchor(
        &fixture.directory,
        SegmentAnchor {
            planted_start: 3,
            sealed_start: 0,
            sealed_end: 2,
        },
    )
    .await
    .unwrap();
    fixture.unlink_log(0);
    fixture.unlink_log(3);
    // An orphan above the first log is scratch whatever the topic.
    fixture.unlink_log(9);

    let recovered = fixture.recover_tiered().await.unwrap();

    assert_eq!(
        layout(&recovered),
        [(6, 8, SegmentLocation::Local)],
        "boot serves nothing from the files without a log"
    );
    assert_eq!(recovered.stems_without_log, [0, 3]);
    assert!(recovered.chain.is_none());
    for path in [
        fixture.index_path(0),
        fixture.index_path(3),
        fixture.anchor_path(3),
    ] {
        assert!(Path::new(&path).exists(), "{path} was swept");
    }
    assert!(!Path::new(&fixture.index_path(9)).exists());
}

/// Without any `.log`, every orphan is below the local log.
#[compio::test]
async fn given_a_tiered_partition_without_a_chain_or_a_log_when_recovering_should_keep_every_orphan()
 {
    let fixture = fixture();
    for start in STARTS {
        fixture.unlink_log(start);
    }

    let recovered = fixture.recover_tiered().await.unwrap();

    assert!(recovered.segments.is_empty());
    assert_eq!(recovered.stems_without_log, STARTS);
    for start in STARTS {
        assert!(Path::new(&fixture.index_path(start)).exists());
    }
}

/// A chain names every segment that left the disk, so the orphans it does
/// not name are scratch, as before.
#[compio::test]
async fn given_a_tiered_partition_with_a_chain_when_recovering_should_sweep_the_orphans_it_does_not_name()
 {
    let fixture = fixture();
    fixture.write_chain(&[]).await;
    fixture.unlink_log(0);

    let recovered = fixture.recover_tiered().await.unwrap();

    assert_eq!(recovered.stems_without_log, Vec::<u64>::new());
    assert!(!Path::new(&fixture.index_path(0)).exists());
}

/// A partition that is not tiered evicts nothing, so its orphans are scratch.
#[compio::test]
async fn given_a_partition_that_is_not_tiered_when_recovering_should_sweep_the_orphans_below_the_first_log()
 {
    let fixture = fixture();
    write_anchor(
        &fixture.directory,
        SegmentAnchor {
            planted_start: 3,
            sealed_start: 0,
            sealed_end: 2,
        },
    )
    .await
    .unwrap();
    fixture.unlink_log(0);
    fixture.unlink_log(3);

    let recovered = fixture
        .recover(None, &PartitionStats::default())
        .await
        .unwrap();

    assert_eq!(recovered.stems_without_log, Vec::<u64>::new());
    for path in [
        fixture.index_path(0),
        fixture.index_path(3),
        fixture.anchor_path(3),
    ] {
        assert!(!Path::new(&path).exists(), "{path} was kept");
    }
}
