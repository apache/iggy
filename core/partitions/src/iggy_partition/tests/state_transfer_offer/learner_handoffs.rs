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
use crate::LinkGeneration;
use crate::offset_storage::{decode_offset_generation, persist_offset_with_generation};
use crate::segment_anchor::{SegmentAnchor, anchor_path, read_anchor, write_anchor};
use crate::state_transfer::{
    AppendReservation, CONSUMER_OFFSETS_LINKED_VERSION, CONSUMER_OFFSETS_MAGIC,
    ConsumerOffsetsWire, ConsumerOffsetsWireError, LocalExpiry, PartitionInstallError,
    PartitionStateTransferOffer,
};
use consensus::{
    ConfigurationEpoch, ConsensusClock, GroupConfiguration, Learner, LearnerSet, ReplicaSet,
};
use iggy_common::StorageIncarnation;
use server_common::send_messages::stamp_prepare_for_persistence;
use std::time::Duration;

const ANCHOR: SegmentAnchor = SegmentAnchor {
    sealed_start: 0,
    sealed_end: 0,
    planted_start: 100,
};
// Each kind carries an offset in the gap, the last plausible position,
// and positions at and above the exclusive end of the reservation.
const STORED: [(u32, u64); 4] = [(7, 5), (8, 99), (9, 100), (10, 101)];
const EXPECTED: [(u32, u64); 4] = [(7, 5), (8, 99), (9, 0), (10, 0)];

#[compio::test]
async fn given_a_wal_only_learner_when_offered_legacy_empty_should_protect_the_matching_batch() {
    let root = tempfile::tempdir().unwrap();
    let (mut learner, batch) =
        Box::pin(learner_with_unreplayed_batch(&offsets_config(&root))).await;
    let op = batch.header().op;
    let offsets = empty_offsets_at(&batch, 2).encode();
    assert_empty_offer_keeps_wal(&mut learner, &batch, &offsets);

    // The other checkpoint proves that the held prepare at the same op is a fork.
    let other = checksummed_segment_prepare(op, 0, 0, b"other history");
    assert_ne!(other.header().checksum, batch.header().checksum);
    learner
        .queue_state_transfer_install(op, vec![], &empty_offsets_at(&other, 1).encode(), 0)
        .unwrap();
}

#[compio::test]
async fn given_a_wal_only_learner_when_expiry_is_offered_should_require_the_last_offset() {
    let root = tempfile::tempdir().unwrap();
    let (mut learner, batch) =
        Box::pin(learner_with_unreplayed_batch(&offsets_config(&root))).await;
    let expiry = LocalExpiry {
        group: learner.namespace().inner(),
        incarnation: learner.created_revision(),
        start: 0,
        through: 0,
    };
    let wire = empty_offsets_at(&batch, 1);
    let short = wire.encode_with_expiry(expiry);
    assert_eq!(ConsumerOffsetsWire::decode(&short).unwrap(), wire);
    assert_empty_offer_keeps_wal(&mut learner, &batch, &short);

    let starts_inside_batch = empty_offsets_at(&batch, 2).encode_with_expiry(LocalExpiry {
        start: 1,
        through: 1,
        ..expiry
    });
    assert_empty_offer_keeps_wal(&mut learner, &batch, &starts_inside_batch);

    let covered = empty_offsets_at(&batch, 2).encode_with_expiry(LocalExpiry {
        through: 1,
        ..expiry
    });
    learner
        .queue_state_transfer_install(batch.header().op, vec![], &covered, 0)
        .unwrap();
}

async fn learner_with_unreplayed_batch(
    config: &PartitionsConfig,
) -> (
    Box<IggyPartition<Rc<IggyMessageBus>>>,
    Message<PrepareHeader>,
) {
    let donor = Box::new(test_partition_on_shared_bus(1));
    let prepare = consensus::seal_prepare_capacity(
        checksumless_send_request(donor.namespace(), 2).project(donor.consensus()),
        donor.dedup().capacity(),
    );
    let timestamp = prepare.header().timestamp;
    let (batch, _, _) = stamp_prepare_for_persistence(prepare, 0, timestamp).unwrap();
    let mut learner = learner_of(&donor, 1);
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut journal = journal::PartitionPrepareJournal::open(
        &Path::new(&directory).join("prepares-0"),
        learner.namespace().inner(),
        learner.created_revision(),
    )
    .await
    .unwrap();
    journal.append(batch.clone().into_frozen()).await.unwrap();
    drop(journal);
    crate::state_transfer::mark_materialization_missing(&directory, learner.created_revision())
        .await
        .unwrap();
    Box::pin(open_disk_partition(&mut learner, config)).await;
    assert!(learner.requires_state_transfer() && learner.uses_local_expiry());
    assert_eq!(learner.offset_frontier(), 0);
    assert!(matches!(learner.log.segments().as_slice(), [tail] if tail.size.as_bytes_u64() == 0));
    assert!(!learner.log.journal().inner.holds_op(batch.header().op));
    let wal = learner.persistence.as_ref().unwrap();
    assert!(matches!(&*wal.unreplayed_messages(), [held]
        if (held.op, held.checksum, held.start, held.end) == (1, batch.header().checksum, 0, 1)));
    assert_eq!(wal.checksum(1), Some(batch.header().checksum));
    (learner, batch)
}

fn empty_offsets_at(checkpoint: &Message<PrepareHeader>, next_offset: u64) -> ConsumerOffsetsWire {
    ConsumerOffsetsWire {
        prepare_checksum: Some(checkpoint.header().checksum),
        checkpoint_prepare: checkpoint.as_slice().to_vec(),
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        next_offset,
        ..Default::default()
    }
}

fn assert_empty_offer_keeps_wal(
    learner: &mut IggyPartition<Rc<IggyMessageBus>>,
    batch: &Message<PrepareHeader>,
    offsets: &[u8],
) {
    let header = batch.header();
    let result = learner.queue_state_transfer_install(header.op, vec![], offsets, 0);
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::Offsets(
                ConsumerOffsetsWireError::InvalidAppendReservation
            ))
        ),
        "{result:?}"
    );
    assert!(learner.transition.is_none());
    let wal = learner.persistence.as_ref().unwrap();
    assert_eq!(wal.checkpoint_op(), 0);
    assert_eq!(wal.checksum(header.op), Some(header.checksum));
}

#[compio::test]
async fn given_cancelled_singleton_expiry_when_cleanup_recovers_should_transfer_the_proof_and_append()
 {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let mut donor = Box::pin(reserved_origin(&config)).await;
    let directory = config.get_partition_path(1, 1, 0);
    let log = Path::new(&directory).join("00000000000000000000.log");
    let index = log.with_extension("index");
    let proof = LocalExpiry {
        group: donor.namespace().inner(),
        incarnation: donor.created_revision(),
        start: 0,
        through: 0,
    };

    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    let (started, release, finished) =
        crate::io::test_file_op::hold(index.to_str().unwrap().to_owned(), 0);
    let mut cleaner = Box::pin(donor.remove_sealed_segments_up_to(0));
    assert!(matches!(
        futures::future::select(started, cleaner.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(cleaner);
    assert!(!log.exists());
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(proof));
    release.send(()).unwrap();
    finished.await.unwrap();
    donor.settle_inline_retention_io().await.unwrap();
    assert!(donor.fatal().is_none());
    assert!(!donor.serves_state_transfer());
    assert!(!donor.handover_drained());
    assert_eq!(
        (
            donor.migration_start_offset(),
            donor.offset_frontier(),
            donor.mint_frontier()
        ),
        (0, 1, 100)
    );

    std::fs::remove_dir(&index).unwrap();
    let removed = Box::pin(donor.remove_sealed_segments_up_to(0)).await;
    assert_eq!((removed.segments, removed.messages), (1, 1));
    assert_eq!(donor.stats.messages_count_inconsistent(), 0);
    assert!(!index.exists());
    assert_eq!(donor.migration_start_offset(), 1);
    let offer = Box::pin(donor.state_transfer_offer(&config)).await.unwrap();
    assert!(offer.segments.is_empty());
    let receiver_root = tempfile::tempdir().unwrap();
    let receiver_config = offsets_config(&receiver_root);
    let mut learner = learner_of(&donor, 1);
    Box::pin(open_disk_partition(&mut learner, &receiver_config)).await;
    Box::pin(install_offer(
        &mut learner,
        &receiver_config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    let receiver_dir = receiver_config.get_partition_path(1, 1, 0);
    assert_eq!(LocalExpiry::read(&receiver_dir).await.unwrap(), Some(proof));
    assert_eq!(learner.handover_append_reservation(), Some(100));

    Box::pin(append_one(&mut donor, &config, 2)).await;
    assert_eq!(donor.offset_frontier(), 101);
    let logs = segment_file_bytes(Path::new(&directory));
    assert_eq!(logs.len(), 1);
    let header = decode_batch_slice(&logs[0]).unwrap().header;
    assert_eq!((header.base_offset, header.message_count), (100, 1));
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(proof));
}

#[compio::test]
async fn given_expired_singleton_when_reanchored_should_offer_both_expiries_without_install() {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let mut donor = Box::new(test_partition_on_shared_bus(1));
    Box::pin(open_disk_partition(&mut donor, &config)).await;
    donor.set_offset_reservation_lease(test_lease(99));
    Box::pin(append_one(&mut donor, &config, 1)).await;
    Box::pin(rotate_checkpoint_and_expire(&mut donor, &config, 1)).await;

    let directory = config.get_partition_path(1, 1, 0);
    let prefix = LocalExpiry {
        group: donor.namespace().inner(),
        incarnation: donor.created_revision(),
        start: 0,
        through: 0,
    };
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(prefix));
    let journal::superblock::SuperblockContents::Present(bytes) =
        PingPongSuperblock::inspect(Path::new(&directory))
            .await
            .unwrap()
    else {
        panic!("missing persisted append reservation");
    };
    let state = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
    assert_eq!(state.offset_reserved, 100);
    donor.restore_offset_frontier(Some(&state));
    Box::pin(donor.reanchor_to_offset_frontier(&config))
        .await
        .unwrap();
    assert_eq!((donor.offset_frontier(), donor.mint_frontier()), (1, 100));

    Box::pin(append_one(&mut donor, &config, 2)).await;
    assert_eq!(donor.offset_frontier(), 101);
    Box::pin(rotate_checkpoint_and_expire(&mut donor, &config, 101)).await;

    let expiry = LocalExpiry {
        through: 100,
        ..prefix
    };
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(expiry));
    let offer = Box::pin(donor.state_transfer_offer(&config)).await.unwrap();
    assert!(offer.segments.is_empty());
    let offsets = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    assert_eq!(*offer.offsets.1, offsets.encode_with_expiry(expiry));
}

async fn rotate_checkpoint_and_expire(
    donor: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
    next: u64,
) {
    Box::pin(donor.rotate_segment_at(config, next))
        .await
        .unwrap();
    let wal = Rc::clone(donor.persistence.as_ref().unwrap());
    wal.request_checkpoint();
    Box::pin(donor.checkpoint_persistence(config)).await;
    wal.drain_with_timeout(compio::time::sleep).await.unwrap();
    let removed = Box::pin(donor.remove_sealed_segments_up_to(next - 1)).await;
    assert_eq!((removed.segments, removed.messages), (1, 1));
}

#[compio::test]
async fn given_expiry_cleanup_pending_at_restart_should_finish_the_old_sidecars_before_opening() {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let mut donor = Box::pin(reserved_origin(&config)).await;
    let namespace = donor.namespace();
    let revision = donor.created_revision();
    let runtime = donor.runtime_options();
    let directory = config.get_partition_path(1, 1, 0);
    let index = Path::new(&directory).join("00000000000000000000.index");
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    assert_eq!(
        Box::pin(donor.remove_sealed_segments_up_to(0))
            .await
            .segments,
        0
    );
    let frontier = donor.offset_frontier();
    let proof = LocalExpiry {
        group: namespace.inner(),
        incarnation: revision,
        start: 0,
        through: frontier - 1,
    };
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(proof));
    drop(donor);

    let (mut wal, _) = PartitionPersistence::open(
        &Path::new(&directory).join(format!("prepares-{revision}")),
        namespace.inner(),
        revision,
    )
    .await
    .unwrap();
    for recovered in [false, true] {
        if recovered {
            std::fs::remove_dir(&index).unwrap();
            std::fs::write(&index, b"orphan").unwrap();
        }
        let evidence = crate::WalRecoveryEvidence::read(
            &directory,
            namespace,
            revision,
            frontier,
            config.disk_io,
        )
        .await
        .unwrap();
        let layout = Box::pin(crate::load_wal_segments(
            &config,
            namespace,
            runtime,
            &PartitionStats::default(),
            Rc::get_mut(&mut wal).unwrap(),
            evidence,
            None,
        ))
        .await;
        if recovered {
            assert_eq!(layout.unwrap().first_start, Some(100));
            assert!(!index.exists());
        } else {
            assert!(matches!(
                layout,
                Err(crate::PartitionRecoveryError::Iggy(
                    IggyError::CannotDeleteFile
                ))
            ));
            assert!(index.is_dir());
        }
        assert!(!index.with_extension("log").exists());
        assert_eq!(LocalExpiry::read(&directory).await.unwrap(), Some(proof));
        assert_eq!(wal.segment_checkpoint().unwrap().next_offset, 100);
    }
}

#[compio::test]
async fn given_pending_local_expiry_when_install_reuses_the_front_should_keep_the_installed_files()
{
    let origin_root = tempfile::tempdir().unwrap();
    let origin_config = offsets_config(&origin_root);
    let mut origin = Box::pin(reserved_origin(&origin_config)).await;
    let offer = Box::pin(origin.state_transfer_offer(&origin_config))
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let mut learner = learner_of(&origin, 1);
    Box::pin(open_disk_partition(&mut learner, &config)).await;
    Box::pin(install_offer(
        &mut learner,
        &config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    let directory = config.get_partition_path(1, 1, 0);
    let log = Path::new(&directory).join("00000000000000000000.log");
    let index = log.with_extension("index");
    let original = std::fs::read(&log).unwrap();
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    let removed = Box::pin(learner.remove_sealed_segments_up_to(0)).await;
    assert_eq!(removed.segments, 0);
    assert!(learner.local_expiry_pending());
    assert!(!log.exists());

    std::fs::remove_dir(&index).unwrap();
    Box::pin(install_offer(
        &mut learner,
        &config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert!(!learner.local_expiry_pending());
    assert_eq!(learner.retention_retry_deadline(), None);
    assert_eq!(LocalExpiry::read(&directory).await.unwrap(), None);
    Box::pin(settle_partition_io(&mut learner, &config)).await;
    assert_eq!(std::fs::read(&log).unwrap(), original);
    assert!(std::fs::metadata(&index).unwrap().len() > 0);
}

#[compio::test]
async fn given_a_local_expiry_that_unlinked_the_front_log_when_its_cleanup_waits_should_not_serve_the_front()
 {
    let root = tempfile::tempdir().unwrap();
    let config = offsets_config(&root);
    let mut donor = Box::pin(reserved_origin(&config)).await;
    let offer = Box::pin(donor.state_transfer_offer(&config)).await.unwrap();
    let front = offer.segments[0].entry.frontier;
    assert!(donor.holds_segment_log(front));
    let directory = config.get_partition_path(1, 1, 0);
    let log = Path::new(&directory).join("00000000000000000000.log");
    let index = log.with_extension("index");
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();

    let removed = Box::pin(donor.remove_sealed_segments_up_to(0)).await;

    assert_eq!(removed.segments, 0);
    assert!(donor.local_expiry_pending());
    assert!(!log.exists());
    assert_eq!(
        donor
            .log
            .segments()
            .first()
            .map(|segment| segment.start_offset),
        Some(front),
        "the front stays listed until its cleanup is accepted"
    );
    assert!(
        !donor.holds_segment_log(front),
        "a chunk read that lands now would serve the unlinked front"
    );
}

#[compio::test]
async fn given_a_reserved_tail_when_two_learners_install_should_preserve_offsets_and_the_gap() {
    let origin_root = tempfile::tempdir().unwrap();
    let origin_config = offsets_config(&origin_root);
    let mut origin = Box::pin(reserved_origin(&origin_config)).await;
    let offer = Box::pin(origin.state_transfer_offer(&origin_config))
        .await
        .unwrap();
    assert_eq!(offer.commit_op, 1);
    assert_eq!(offer.segments.len(), 1);
    assert_eq!(offer.segments[0].entry.frontier, 0);

    let first_root = tempfile::tempdir().unwrap();
    let first_config = offsets_config(&first_root);
    // The offer and local boot start with the same unchecked offset files.
    let offered = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    assert_eq!(offered.consumers, STORED);
    assert_eq!(offered.groups, STORED);
    crate::clamp_consumer_offsets(&origin, origin.namespace())
        .await
        .unwrap();
    assert_positions(&origin, 1, 100);
    let mut first = learner_of(&origin, 1);
    Box::pin(open_disk_partition(&mut first, &first_config)).await;
    Box::pin(install_offer(
        &mut first,
        &first_config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert_positions(&first, 1, 100);
    assert_eq!(first.handover_append_reservation(), Some(100));
    let first_dir = first_config.get_partition_path(1, 1, 0);
    assert_eq!(read_anchor(&first_dir, 100).await.unwrap(), Some(ANCHOR));
    drop(origin);
    drop(origin_root);

    // Enter the new singleton at the installed checkpoint. The next request
    // must be stamped by the learner that received the reservation.
    let next = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[1]).unwrap(),
        &[StorageIncarnation::from(1_u128)],
    )
    .unwrap();
    first
        .consensus()
        .enter_configuration_in_place(next, 1)
        .unwrap();
    assert!(first.consensus().is_acting_primary());
    Box::pin(append_one(&mut first, &first_config, 2)).await;
    assert_positions(&first, 101, 101);
    let second_root = tempfile::tempdir().unwrap();
    let second_config = offsets_config(&second_root);
    let mut second = learner_of(&first, 2);
    Box::pin(open_disk_partition(&mut second, &second_config)).await;

    let offer = Box::pin(first.state_transfer_offer(&first_config))
        .await
        .unwrap();
    assert_eq!(offer.commit_op, 2);
    let logs = offered_segment_bytes(&offer);
    assert_eq!(logs.len(), 2);
    for (bytes, offset) in logs.iter().zip([0, 100]) {
        let header = decode_batch_slice(bytes).unwrap().header;
        assert_eq!(
            (header.base_offset, header.message_count, header.linked),
            (offset, 1, None)
        );
    }

    Box::pin(assert_unproven_installs_refused(
        &mut second,
        &second_config,
        &offer,
    ))
    .await;

    Box::pin(install_offer(
        &mut second,
        &second_config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert_positions(&second, 101, 101);
    let namespace = second.namespace();
    drop(second);
    Box::pin(assert_installed_gap_reopens(
        &second_config,
        namespace,
        &logs,
    ))
    .await;
    Box::pin(assert_unproven_offers_refused(&mut first, &first_config)).await;
}

#[compio::test]
async fn given_a_reserved_tail_and_a_peer_link_position_when_a_learner_installs_should_keep_both() {
    const LINK_GROUP: u32 = 3;
    const PULLED: LinkGeneration = LinkGeneration {
        revision: 7,
        view: 4,
    };
    let origin_root = tempfile::tempdir().unwrap();
    let origin_config = offsets_config(&origin_root);
    let mut origin = Box::pin(reserved_origin(&origin_config)).await;
    let link_offset = origin
        .persisted_offset_path(ConsumerKind::ExternalGroup, LINK_GROUP)
        .unwrap();
    persist_offset_with_generation(&DiskStorage::default(), &link_offset, 0, PULLED, true)
        .await
        .unwrap();
    let namespace = origin.namespace();
    crate::partition_storage::recover_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut origin,
        &origin_config,
        namespace,
    )
    .await
    .unwrap();

    let offer = Box::pin(origin.state_transfer_offer(&origin_config))
        .await
        .unwrap();
    assert_eq!(
        offer.offsets.1[CONSUMER_OFFSETS_MAGIC.len()],
        CONSUMER_OFFSETS_LINKED_VERSION
    );
    let offered = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    assert_eq!(
        offered.reserved_append_offset,
        Some(AppendReservation {
            offset: ANCHOR.planted_start,
            sealed_start: Some(ANCHOR.sealed_start),
        })
    );
    assert_eq!(offered.link_generation(LINK_GROUP), PULLED);

    let learner_root = tempfile::tempdir().unwrap();
    let learner_config = offsets_config(&learner_root);
    let mut learner = learner_of(&origin, 1);
    Box::pin(open_disk_partition(&mut learner, &learner_config)).await;
    Box::pin(install_offer(
        &mut learner,
        &learner_config,
        &offer,
        &offer.offsets.1,
    ))
    .await
    .unwrap();

    assert_eq!(
        (learner.offset_frontier(), learner.mint_frontier()),
        (1, 100)
    );
    assert_eq!(learner.handover_append_reservation(), Some(100));
    let learner_dir = learner_config.get_partition_path(1, 1, 0);
    assert_eq!(read_anchor(&learner_dir, 100).await.unwrap(), Some(ANCHOR));
    assert_eq!(learner.external_group_offset(LINK_GROUP), Some(0));
    assert_eq!(
        learner.durable_consumer_offsets.link_generation(LINK_GROUP),
        PULLED
    );
    let file = std::fs::read(
        learner
            .persisted_offset_path(ConsumerKind::ExternalGroup, LINK_GROUP)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(decode_offset_generation(&file), Some(PULLED));
}

async fn assert_unproven_installs_refused(
    receiver: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
    offer: &PartitionStateTransferOffer,
) {
    // A peer using the previous offsets format can send the same segments
    // and checkpoint without a gap proof. Check refusal before publication.
    let offsets = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    let wrong_predecessor = SegmentAnchor {
        sealed_end: 1,
        ..ANCHOR
    };
    for unproven in [
        offsets.encode(),
        offsets.encode_with_anchors(&[wrong_predecessor]),
    ] {
        let refused = Box::pin(install_offer(receiver, config, offer, &unproven)).await;
        assert!(
            matches!(
                refused,
                Err(PartitionInstallError::SegmentSetHole {
                    previous_end: 0,
                    next_start: 100
                })
            ),
            "{refused:?}"
        );
    }
    assert_eq!(
        (
            receiver.consensus().commit_min(),
            receiver.offset_frontier()
        ),
        (0, 0)
    );
    let dir = config.get_partition_path(1, 1, 0);
    assert_eq!(read_anchor(&dir, 100).await.unwrap(), None);
}

async fn assert_installed_gap_reopens(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    logs: &[Vec<u8>],
) {
    let dir = config.get_partition_path(1, 1, 0);
    assert_eq!(segment_file_bytes(Path::new(&dir)), logs);
    assert_eq!(read_anchor(&dir, 100).await.unwrap(), Some(ANCHOR));
    let (wal, _) =
        PartitionPersistence::open(&Path::new(&dir).join("prepares-0"), namespace.inner(), 0)
            .await
            .unwrap();
    assert_eq!(wal.checkpoint_op(), 2);
    let cursor = wal.segment_checkpoint().unwrap();
    assert_eq!((cursor.start_offset, cursor.next_offset), (100, 101));
    let reopened = Box::pin(crate::load_persisted_segments_with_checkpoint(
        config,
        namespace,
        config.segment_size,
        false,
        &PartitionStats::default(),
        Some(cursor),
    ))
    .await
    .unwrap();
    let bounds: Vec<_> = reopened
        .segments
        .iter()
        .map(|entry| (entry.segment.start_offset, entry.segment.end_offset))
        .collect();
    assert_eq!(bounds, [(0, 0), (100, 100)]);
}

async fn reserved_origin(config: &PartitionsConfig) -> Box<IggyPartition<Rc<IggyMessageBus>>> {
    let mut origin = Box::new(test_partition_on_shared_bus(1));
    Box::pin(open_disk_partition(&mut origin, config)).await;
    origin.set_offset_reservation_lease(test_lease(99));
    Box::pin(append_one(&mut origin, config, 1)).await;

    // Resume the lease recorded for the first send, as boot does after losing
    // an acknowledged tail. Consumer files from before the loss survive it.
    let dir = config.get_partition_path(1, 1, 0);
    let journal::superblock::SuperblockContents::Present(bytes) =
        PingPongSuperblock::inspect(Path::new(&dir)).await.unwrap()
    else {
        panic!("the first send must have reserved its offsets");
    };
    let state = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
    assert_eq!(state.offset_reserved, 100);
    origin.restore_offset_frontier(Some(&state));
    Box::pin(origin.reanchor_to_offset_frontier(config))
        .await
        .unwrap();
    for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
        for (id, value) in STORED {
            persist_offset(
                &origin.persisted_offset_path(kind, id).unwrap(),
                value,
                true,
            )
            .await
            .unwrap();
        }
    }
    let namespace = origin.namespace();
    crate::partition_storage::recover_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut origin,
        config,
        namespace,
    )
    .await
    .unwrap();
    origin
}

async fn assert_unproven_offers_refused(
    donor: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
) {
    let dir = config.get_partition_path(1, 1, 0);
    std::fs::remove_file(anchor_path(&dir, 100)).unwrap();
    for evidence in [
        None,
        Some(SegmentAnchor {
            sealed_end: 1,
            ..ANCHOR
        }),
    ] {
        if let Some(anchor) = evidence {
            write_anchor(&dir, anchor).await.unwrap();
        }
        let refused = Box::pin(donor.state_transfer_offer(config)).await;
        assert!(
            matches!(
                refused,
                Err(PartitionTransferUnavailable::UnprovenAppendReservation { offset: 100 })
            ),
            "gap evidence {evidence:?}: {refused:?}"
        );
    }
}

fn learner_of(
    donor: &IggyPartition<Rc<IggyMessageBus>>,
    node: u8,
) -> Box<IggyPartition<Rc<IggyMessageBus>>> {
    let configuration = donor.consensus().configuration();
    let learner = Learner {
        node,
        incarnation: StorageIncarnation::from(u128::from(node)),
    };
    let mut consensus = VsrConsensus::learner(
        TEST_CLUSTER,
        node,
        configuration,
        LearnerSet::new(&configuration.members(), &[learner]).unwrap(),
        donor.namespace().inner(),
        Rc::new(IggyMessageBus::new(0)),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .unwrap();
    consensus.set_view(donor.consensus().view());
    consensus.set_log_view(donor.consensus().log_view());
    consensus.init();
    assert!(consensus.is_learner());
    Box::new(IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        donor.effective_segment_size(),
    ))
}

async fn open_disk_partition(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
) {
    let dir = config.get_partition_path(1, 1, 0);
    set_offset_dirs_under(partition, Path::new(&dir));
    partition.set_partition_dir(dir.clone());
    partition.set_runtime_options(iggy_common::TopicRuntimeOptions {
        segment_size: Some(config.segment_size),
        preallocate_segments: Some(false),
        ..Default::default()
    });
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(config, 0).await.unwrap();
    partition.set_superblock(Rc::new(PingPongSuperblock::open(&dir).await.unwrap()), None);
    partition.open_persistence().await.unwrap();
}

async fn append_one(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
    op: u64,
) {
    compio::time::timeout(Duration::from_secs(5), async {
        while !partition.persist_superblock_if_needed().await {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let request = history_send_request(partition, op, 0);
        Box::pin(partition.on_request(request, None)).await;
        assert_eq!(partition.consensus().sequencer().current_sequence(), op);
        while partition.consensus().commit_min() < op {
            Box::pin(partition.drive_persistence()).await;
            let mut loopback = Vec::new();
            partition.consensus().drain_loopback_into(&mut loopback);
            for ack in loopback {
                Box::pin(
                    partition.on_ack(ack.try_into_typed::<PrepareOkHeader>().unwrap(), config),
                )
                .await;
            }
            Box::pin(partition.commit_journal(config)).await;
            assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("singleton must commit the client send");
    assert!(
        Box::pin(partition.flush_committed_messages(config))
            .await
            .unwrap()
    );
}

async fn install_offer(
    receiver: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
    offer: &PartitionStateTransferOffer,
    offsets: &[u8],
) -> Result<(), PartitionInstallError> {
    assert!(receiver.consensus().is_learner());
    let mut staged = Vec::with_capacity(offer.segments.len());
    for (segment, bytes) in offer.segments.iter().zip(offered_segment_bytes(offer)) {
        staged.push(
            receiver
                .spill_transfer_segment(&segment.entry, bytes, None)
                .await
                .unwrap(),
        );
    }
    let outcome = Box::pin(receiver.install_state_transfer_with_chain(
        config,
        offer.commit_op,
        staged,
        offsets,
        offer.chain.as_ref().map(|chain| chain.1.as_slice()),
    ))
    .await?;
    assert_eq!(outcome.applied_commit_op, offer.commit_op);
    Ok(())
}

fn assert_positions(partition: &IggyPartition<Rc<IggyMessageBus>>, committed: u64, append: u64) {
    assert_eq!(
        (partition.offset_frontier(), partition.mint_frontier()),
        (committed, append)
    );
    for kind in [ConsumerKind::Consumer, ConsumerKind::ConsumerGroup] {
        let mut retained = partition.retained_consumer_offsets(kind);
        retained.sort_unstable();
        assert_eq!(retained, EXPECTED);
        for (id, offset) in EXPECTED {
            let file = partition.persisted_offset_path(kind, id).unwrap();
            assert_eq!(
                decode_offset_record(&std::fs::read(file).unwrap()),
                OffsetRecord::Value {
                    offset,
                    checksummed: true
                }
            );
        }
    }
}
