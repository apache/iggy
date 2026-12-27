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

use super::super::peer_log::{ORIGIN_ROOT, follower, listed, log_shape, polled, unattached};
use super::super::peer_log_merges::{held, keyed, keyed_origin, remote, store_merged, tail};
use super::super::segment_chain::PREFIX;
use super::*;
use crate::PeerManifestRefusal;
use crate::peer_manifests::PEER_MANIFEST_MACHINE;
use crate::state_machine::{StateMachineError, StateMachineSnapshot};
use crate::state_transfer::{
    ConsumerOffsetsWire, PartitionInstallError, PartitionStateTransferOffer,
};
use iggy_common::PollingStrategy;
use iggy_object_store::{FsStore, MemoryStore, ObjectPrefix, PartitionManifest};

async fn commit_manifest(partition: &mut IggyPartition, manifest: &PartitionManifest) {
    let op = partition.consensus().commit_min() + 1;
    let [request] = partition
        .peer_manifest_requests(manifest, op)
        .unwrap()
        .try_into()
        .unwrap();
    Box::pin(partition.on_request(request, None)).await;
    partition.consensus().advance_commit_max(op);
    Box::pin(partition.commit_journal(&repair_config())).await;
    assert_eq!(partition.committed_peer_manifest(), Some(manifest));
}

async fn offer_of(manifest: &PartitionManifest) -> Rc<PartitionStateTransferOffer> {
    let (_directory, mut donor) = follower(Rc::new(MemoryStore::new()));
    donor.register_builtin_state_machines().unwrap();
    Box::pin(commit_manifest(&mut donor, manifest)).await;
    let offer = Box::pin(donor.state_transfer_offer(&repair_config()))
        .await
        .unwrap();
    assert!(offer.chain.is_none());
    assert!(offer.segments.is_empty());
    offer
}

#[compio::test]
async fn given_a_populated_shadow_when_installing_should_keep_the_prefix_and_follow_later_deltas() {
    let mut origin = Box::pin(keyed_origin(9)).await;
    let segments = &origin.segments;
    let (directory, mut receiver) = follower(Rc::new(FsStore::new(origin.bucket.path())));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    let _ = receiver
        .apply_peer_manifest(&keyed(None, &segments[..2]))
        .unwrap();
    let offered = keyed(None, &segments[..3]);
    let offer = Box::pin(offer_of(&offered)).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert_eq!(receiver.committed_peer_manifest(), Some(&offered));
    assert_eq!(
        log_shape(&receiver),
        (
            vec![remote(0, 1), remote(2, 3), remote(4, 5), tail(6)],
            5,
            true
        )
    );
    let bytes = segments[..3]
        .iter()
        .map(|segment| segment.size)
        .sum::<u64>();
    assert_eq!(held(&receiver), (bytes, 6, bytes));
    assert_eq!(receiver.stats.segments_count_inconsistent(), 4);
    assert_eq!(receiver.stats.current_offset(), 5);
    let expected = Box::pin(polled(&mut origin.partition, PollingStrategy::offset(0), 6)).await;
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(0), 6)).await,
        expected
    );

    let merged = Box::pin(store_merged(&origin.store, &segments[1..3])).await;
    let next = keyed(Some(1), &[merged, segments[3]]);
    Box::pin(commit_manifest(&mut receiver, &next)).await;
    assert_eq!(
        log_shape(&receiver),
        (vec![remote(2, 5), remote(6, 7), tail(8)], 7, true)
    );
    let total_bytes = bytes + segments[3].size;
    assert_eq!(
        held(&receiver),
        (total_bytes - segments[0].size, 6, total_bytes)
    );
    assert_eq!(receiver.stats.segments_count_inconsistent(), 3);
    let expected = Box::pin(polled(&mut origin.partition, PollingStrategy::offset(2), 6)).await;
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 6)).await,
        expected
    );
}

#[compio::test]
async fn given_a_new_shadow_when_installing_one_message_should_accept_offset_zero() {
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    let offer = Box::pin(offer_of(&keyed(None, &[listed(0, 0)]))).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert!(
        receiver
            .store_offset_range_error(ConsumerKind::Consumer, 0)
            .is_none()
    );
    assert_eq!(receiver.stats.messages_count_inconsistent(), 1);
}

#[compio::test]
async fn given_a_peer_manifest_when_the_receiver_follows_another_prefix_or_none_should_refuse_before_install()
 {
    let offer = Box::pin(offer_of(&keyed(None, &[listed(0, 29)]))).await;
    for prefix in [
        None,
        Some(ObjectPrefix {
            created_revision: PREFIX.created_revision + 1,
            ..PREFIX
        }),
    ] {
        let (directory, mut receiver) = unattached();
        receiver.register_builtin_state_machines().unwrap();
        set_offset_dirs_under(&mut receiver, directory.path());
        if let Some(prefix) = prefix {
            receiver.follow_peer_log(ORIGIN_ROOT, prefix).unwrap();
        }
        let before = log_shape(&receiver);
        let error = receiver
            .queue_state_transfer_install(offer.commit_op, vec![], &offer.offsets.1, 0)
            .unwrap_err();
        match (prefix, error) {
            (None, PartitionInstallError::PeerManifest(PeerManifestRefusal::NotFollowing)) => {}
            (
                Some(prefix),
                PartitionInstallError::PeerManifest(PeerManifestRefusal::OtherIncarnation {
                    expected,
                    found,
                }),
            ) => {
                assert_eq!((expected, found), (prefix, PREFIX));
            }
            unexpected => panic!("unexpected receiver and refusal: {unexpected:?}"),
        }
        assert!(receiver.transition.is_none());
        assert!(receiver.committed_peer_manifest().is_none());
        assert_eq!(log_shape(&receiver), before);
    }
}

#[compio::test]
async fn given_a_peer_manifest_when_the_offered_frontier_disagrees_should_refuse_before_install() {
    let offer = Box::pin(offer_of(&keyed(None, &[listed(0, 29)]))).await;
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    let mut wire = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    for next_offset in [0, 29, 31] {
        wire.next_offset = next_offset;
        assert!(matches!(
            receiver.queue_state_transfer_install(offer.commit_op, vec![], &wire.encode(), 0),
            Err(PartitionInstallError::PeerFrontierMismatch { offer_next_offset, manifest_next_offset: 30 }) if offer_next_offset == next_offset
        ));
        assert!(receiver.transition.is_none());
        assert_eq!(receiver.offset_frontier(), 0);
    }
}

#[compio::test]
async fn given_a_shadow_visible_through_39_when_offered_30_should_preserve_the_log_and_checkpoint()
{
    let committed = keyed(None, &[listed(0, 29)]);
    let offer = Box::pin(offer_of(&committed)).await;
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    let superblock = Rc::new(PingPongSuperblock::open(directory.path()).await.unwrap());
    receiver.set_superblock(Rc::clone(&superblock), None);
    Box::pin(receiver.open_persistence()).await.unwrap();
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    let receipt_path = receiver.retry_checkpoint_path(offer.commit_op).unwrap();
    let receipt = std::fs::read(&receipt_path).unwrap();
    let visible = keyed(None, &[listed(0, 29), listed(30, 39)]);
    let _ = receiver.apply_peer_manifest(&visible).unwrap();
    assert!(
        receiver
            .complete_superblock_intent(SuperblockIntent::Advance {
                frontier: 40,
                reserved: 40
            })
            .await
    );
    let persisted = superblock.read_latest().await.unwrap();
    let journal::superblock::SuperblockContents::Present(record) = &persisted else {
        panic!("missing superblock");
    };
    assert_eq!(
        consensus::VsrState::try_from(record.as_slice())
            .unwrap()
            .offset_frontier,
        40
    );

    assert!(matches!(
        receiver.queue_state_transfer_install(offer.commit_op, vec![], &offer.offsets.1, 0),
        Err(PartitionInstallError::OfferRewindsDurableData {
            offer_next_offset: 30,
            local_next_offset: 40
        })
    ));
    assert!(receiver.transition.is_none());
    assert_eq!(
        log_shape(&receiver),
        (vec![remote(0, 29), remote(30, 39), tail(40)], 39, true)
    );
    assert_eq!(receiver.committed_peer_manifest(), Some(&committed));
    assert_eq!(superblock.read_latest().await.unwrap(), persisted);
    assert_eq!(std::fs::read(&receipt_path).unwrap(), receipt);

    let namespace = receiver.namespace();
    let revision = receiver.created_revision();
    drop(receiver);
    let wal = journal::PartitionPrepareJournal::open(
        receipt_path.parent().unwrap(),
        namespace.inner(),
        revision,
    )
    .await
    .unwrap();
    let cursor = wal.segment_checkpoint().unwrap();
    assert_eq!(
        (cursor.start_offset, cursor.length, cursor.next_offset),
        (30, 0, 30)
    );
    assert_eq!(wal.checkpoint_op(), offer.commit_op);
}

#[compio::test]
async fn given_a_queued_shadow_install_when_the_mirror_advances_before_drain_should_refuse_it() {
    let offer = Box::pin(offer_of(&keyed(None, &[listed(0, 29)]))).await;
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    receiver
        .queue_state_transfer_install(offer.commit_op, vec![], &offer.offsets.1, 0)
        .unwrap();
    let _ = receiver
        .apply_peer_manifest(&keyed(None, &[listed(0, 29), listed(30, 39)]))
        .unwrap();
    assert!(matches!(
        Box::pin(finish_install_io(&mut receiver)).await,
        Err(PartitionInstallError::PeerManifest(
            PeerManifestRefusal::GoesBack { .. }
        ))
    ));
    assert_eq!(receiver.offset_frontier(), 40);
    assert!(receiver.committed_peer_manifest().is_none());
}

#[compio::test]
async fn given_a_shadow_when_the_manifest_is_malformed_or_missing_should_refuse_before_install() {
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    let mut manifest = keyed(None, &[listed(0, 29)]);
    let offer = Box::pin(offer_of(&manifest)).await;
    let mut wire = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    manifest.segments[0].size = 0;
    wire.machines = Some(StateMachineSnapshot::from_parts(
        offer.commit_op,
        &[(PEER_MANIFEST_MACHINE, &manifest.encode())],
    ));
    assert!(matches!(
        receiver.queue_state_transfer_install(offer.commit_op, vec![], &wire.encode(), 0),
        Err(PartitionInstallError::StateMachines(
            StateMachineError::Restore {
                id: PEER_MANIFEST_MACHINE,
                ..
            }
        ))
    ));
    wire.machines = None;
    assert!(matches!(
        receiver.queue_state_transfer_install(offer.commit_op, vec![], &wire.encode(), 0),
        Err(PartitionInstallError::PeerFrontierMismatch {
            offer_next_offset: 30,
            manifest_next_offset: 0
        })
    ));
    assert!(receiver.transition.is_none());
    assert!(receiver.committed_peer_manifest().is_none());
}

#[compio::test]
async fn given_an_install_past_drain_when_a_read_side_manifest_arrives_should_defer_it() {
    let offer = Box::pin(offer_of(&keyed(None, &[listed(0, 29)]))).await;
    let (directory, mut receiver) = follower(Rc::new(MemoryStore::new()));
    receiver.register_builtin_state_machines().unwrap();
    set_offset_dirs_under(&mut receiver, directory.path());
    receiver
        .queue_state_transfer_install(offer.commit_op, vec![], &offer.offsets.1, 0)
        .unwrap();
    while !receiver.install_owns_peer_log() {
        assert!(matches!(
            Box::pin(receiver.resume_io(&repair_config())).await,
            crate::PartitionIoStep::Progress
        ));
    }
    let newer = keyed(None, &[listed(0, 29), listed(30, 39)]);
    assert_eq!(
        receiver.apply_peer_manifest(&newer),
        Err(PeerManifestRefusal::InstallInProgress)
    );
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(receiver.offset_frontier(), 30);
    let _ = receiver.apply_peer_manifest(&newer).unwrap();
    assert_eq!(receiver.offset_frontier(), 40);
}
