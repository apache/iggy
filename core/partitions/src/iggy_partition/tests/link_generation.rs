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

//! The link generation that a shadow's position store carries, as the
//! origin's partition keeps it with the external group offset.

use super::*;
use crate::LinkGeneration;
use crate::iggy_partition::link_hold::{LinkHold, LinkHoldCap, kept_from};
use crate::offset_storage::decode_offset_generation;
use crate::state_transfer::{
    CONSUMER_OFFSETS_LINKED_VERSION, CONSUMER_OFFSETS_MAGIC, ConsumerOffsetsWire,
    ConsumerOffsetsWireError,
};
use iggy_binary_protocol::requests::consumer_offsets::StoreLinkOffsetRequest;
use iggy_common::{IggyExpiry, IggyTimestamp};
use journal::durable_storage::DiskStorage;

const LINK_GROUP: u32 = 3;
const LINK_CLIENT: u128 = 77;
const DEMOTED_CLIENT: u128 = 78;
/// The generations of the shadow primaries of views 3 and 4, and of a
/// rebuilt shadow that starts over from an older incarnation.
const DEMOTED: LinkGeneration = LinkGeneration {
    revision: 7,
    view: 3,
};
const PROMOTED: LinkGeneration = LinkGeneration {
    revision: 7,
    view: 4,
};
const REBUILT: LinkGeneration = LinkGeneration {
    revision: 5,
    view: 1,
};
/// The generations of a recovered shadow partition and of the one that
/// replaced it a minute later. A recovery gives a revision in microseconds,
/// past the 32 bits that the owner generation of a store holds of it.
const RECOVERED: LinkGeneration = LinkGeneration {
    revision: 1_766_900_000_000_000,
    view: 5,
};
const REPLACEMENT: LinkGeneration = LinkGeneration {
    revision: 1_766_900_060_000_000,
    view: 1,
};

fn link_store(
    request_id: u64,
    offset: u64,
    generation: LinkGeneration,
) -> Message<RoutedRequestHeader> {
    link_store_of(LINK_CLIENT, request_id, offset, generation)
}

/// The store of a link on client protocol 0.12.8: the owner generation in
/// the header, and the full revision after the body.
fn link_store_of(
    client: u128,
    request_id: u64,
    offset: u64,
    generation: LinkGeneration,
) -> Message<RoutedRequestHeader> {
    let plain = store_offset_request(
        client,
        request_id,
        ConsumerKind::ExternalGroup,
        LINK_GROUP,
        offset,
        AckLevel::Quorum,
    );
    let store = StoreConsumerOffsetRequest::decode_from(plain.body()).unwrap();
    let body = StoreLinkOffsetRequest {
        store,
        created_revision: generation.revision,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    message.as_mut_slice()[header_size..].copy_from_slice(&body);
    message.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = *plain.header();
        header.owner_generation = generation.owner_generation();
        header.size = u32::try_from(total).unwrap();
    })
}

/// The hold of [`LINK_GROUP`] on a topic whose messages never expire, so
/// nothing caps it.
fn link_hold() -> LinkHold {
    LinkHold {
        now: IggyTimestamp::now(),
        message_expiry: IggyExpiry::NeverExpire,
        max_bytes: None,
        holders: vec![LINK_GROUP],
        group_ids_end: u64::from(LINK_GROUP) + 1,
        cap: LinkHoldCap::default(),
    }
}

fn link_delete(request_id: u64) -> Message<RoutedRequestHeader> {
    delete_offset_request_with_ack(
        LINK_CLIENT,
        request_id,
        ConsumerKind::ExternalGroup,
        LINK_GROUP,
        AckLevel::Quorum,
    )
}

/// Submit `request` to the primary `partition`, commit what it proposed and
/// return the status of its reply.
async fn submit<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    request: Message<RoutedRequestHeader>,
) -> u32 {
    let (reply, answered) = consensus::oneshot_channel();
    partition.on_request(request, Some(reply)).await;
    let head = partition.consensus().sequencer().current_sequence();
    partition.consensus().advance_commit_max(head);
    partition.commit_journal(&repair_config()).await;
    settle_partition_io(partition, &repair_config()).await;
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    answered.await.unwrap().header().status
}

fn stale() -> u32 {
    IggyError::ConsumerGroupPartitionNotOwned(LINK_CLIENT, 0).as_code()
}

#[compio::test]
async fn given_a_link_position_of_a_newer_generation_when_a_late_store_of_an_older_one_arrives_should_deny_it_until_a_delete_resets_it()
 {
    let directory = tempfile::tempdir().unwrap();
    let (mut origin, _) = recording_partition();
    set_offset_dirs_under(&mut origin, directory.path());

    let promoted = submit(&mut origin, link_store(1, 39, PROMOTED)).await;
    // The demoted primary decided its store while it still led view 3.
    let late = submit(&mut origin, link_store(2, 14, DEMOTED)).await;

    assert_eq!(
        origin.external_group_offset(LINK_GROUP),
        Some(39),
        "the late store of the demoted primary moved the link position back"
    );
    assert_eq!((promoted, late), (0, stale()));
    assert_eq!(
        submit(&mut origin, link_store(3, 40, PROMOTED)).await,
        0,
        "the primary stores again in its own generation"
    );

    assert_eq!(submit(&mut origin, link_delete(4)).await, 0);
    assert_eq!(submit(&mut origin, link_store(5, 5, REBUILT)).await, 0);

    assert_eq!(origin.external_group_offset(LINK_GROUP), Some(5));
}

#[compio::test]
async fn given_a_late_store_queued_behind_a_newer_one_when_the_newer_one_commits_should_deny_it() {
    let directory = tempfile::tempdir().unwrap();
    // Backups that do not answer keep the first store in the pipeline.
    let (mut origin, _) = recording_partition_at(0, 3);
    set_offset_dirs_under(&mut origin, directory.path());
    let (promoted, promoted_reply) = consensus::oneshot_channel();
    let (late, late_reply) = consensus::oneshot_channel();

    origin
        .on_request(link_store(1, 39, PROMOTED), Some(promoted))
        .await;
    origin
        .on_request(link_store_of(DEMOTED_CLIENT, 1, 14, DEMOTED), Some(late))
        .await;
    assert_eq!(origin.consensus().request_queue_len(), 1);
    origin.consensus().advance_commit_max(1);
    origin.commit_journal(&repair_config()).await;
    settle_partition_io(&mut origin, &repair_config()).await;

    assert!(origin.fatal().is_none(), "{:?}", origin.fatal());
    assert_eq!(promoted_reply.await.unwrap().header().status, 0);
    assert_eq!(late_reply.await.unwrap().header().status, stale());
    assert_eq!(origin.external_group_offset(LINK_GROUP), Some(39));
}

#[compio::test]
async fn given_the_position_of_a_recovered_shadow_when_its_replacement_stores_in_a_lower_view_should_take_and_hold_that_position()
 {
    let directory = tempfile::tempdir().unwrap();
    let (mut origin, _) = recording_partition();
    set_offset_dirs_under(&mut origin, directory.path());
    assert_eq!(submit(&mut origin, link_store(1, 39, RECOVERED)).await, 0);

    let replacement = submit(&mut origin, link_store(2, 5, REPLACEMENT)).await;
    let replaced = submit(&mut origin, link_store_of(DEMOTED_CLIENT, 1, 40, RECOVERED)).await;

    assert_eq!(
        (replacement, replaced),
        (0, stale()),
        "both revisions fill the 32 bits that the owner generation holds, so only the full \
         revision tells the replacement from the shadow it replaced"
    );
    assert_eq!(origin.external_group_offset(LINK_GROUP), Some(5));
    assert_eq!(
        origin.link_kept_from(&link_hold()),
        Some(kept_from(5)),
        "a removal would take what the replacement has not pulled yet"
    );
}

#[test]
fn given_a_store_that_a_newer_one_overtook_in_the_log_when_applied_should_change_nothing() {
    let (origin, _) = recording_partition();
    let tracked = Some(DurableOffsetState {
        committed_offset: 39,
        persisted_high_water: 39,
        generation: PROMOTED,
        recovered: false,
    });
    let late = PendingConsumerOffsetCommit {
        kind: ConsumerKind::ExternalGroup,
        consumer_id: LINK_GROUP,
        mutation: PendingConsumerOffsetMutation::Upsert(14),
        geo_effects: true,
        auto_commit: false,
        owner_generation: DEMOTED.owner_generation(),
        link_revision: Some(DEMOTED.revision),
    };

    let plan = origin.plan_consumer_offset_effect(late, tracked, 0);

    assert!(matches!(
        plan.action,
        ConsumerOffsetAction::Ready(state) if state == tracked
    ));
    assert_eq!(plan.emptied_at, None);
}

#[compio::test]
async fn given_a_stored_link_generation_when_the_origin_boots_again_should_still_deny_an_older_store()
 {
    let directory = tempfile::tempdir().unwrap();
    let config = offsets_config(&directory);
    let namespace = IggyNamespace::new(1, 1, 0);
    let external = config.get_external_group_offsets_path(1, 1, 0);
    let (mut origin, _) = recording_partition();
    for (kind, path) in ConsumerKind::ALL.into_iter().zip([
        config.get_consumer_offsets_path(1, 1, 0),
        config.get_consumer_group_offsets_path(1, 1, 0),
        external.clone(),
    ]) {
        std::fs::create_dir_all(&path).unwrap();
        origin.consumer_offset_dirs[kind.index()] = Some(path);
    }
    assert_eq!(submit(&mut origin, link_store(1, 39, PROMOTED)).await, 0);
    let file = std::fs::read(format!("{external}/{LINK_GROUP}")).unwrap();
    assert_eq!(decode_offset_generation(&file), Some(PROMOTED));

    let (mut restarted, _) = recording_partition();
    crate::partition_storage::configure_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut restarted,
        &config,
        namespace,
    )
    .await
    .unwrap();

    assert_eq!(
        submit(&mut restarted, link_store(2, 14, DEMOTED)).await,
        stale()
    );
    assert_eq!(restarted.external_group_offset(LINK_GROUP), Some(39));
}

#[compio::test]
async fn given_the_position_of_a_replacement_shadow_when_the_origin_boots_again_should_still_deny_the_shadow_it_replaced()
 {
    let directory = tempfile::tempdir().unwrap();
    let config = offsets_config(&directory);
    let external = config.get_external_group_offsets_path(1, 1, 0);
    let (mut origin, _) = recording_partition();
    for (kind, path) in ConsumerKind::ALL.into_iter().zip([
        config.get_consumer_offsets_path(1, 1, 0),
        config.get_consumer_group_offsets_path(1, 1, 0),
        external.clone(),
    ]) {
        std::fs::create_dir_all(&path).unwrap();
        origin.consumer_offset_dirs[kind.index()] = Some(path);
    }
    assert_eq!(submit(&mut origin, link_store(1, 5, REPLACEMENT)).await, 0);
    let file = std::fs::read(format!("{external}/{LINK_GROUP}")).unwrap();
    assert_eq!(decode_offset_generation(&file), Some(REPLACEMENT));

    let (mut restarted, _) = recording_partition();
    crate::partition_storage::configure_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut restarted,
        &config,
        IggyNamespace::new(1, 1, 0),
    )
    .await
    .unwrap();

    assert_eq!(
        restarted
            .durable_consumer_offsets
            .link_generation(LINK_GROUP),
        REPLACEMENT
    );
    assert_eq!(
        submit(&mut restarted, link_store(2, 39, RECOVERED)).await,
        stale(),
        "the replaced shadow names a higher view, which only the full revision outranks"
    );
    assert_eq!(restarted.external_group_offset(LINK_GROUP), Some(5));
}

#[compio::test]
async fn given_a_damaged_link_generation_when_the_origin_boots_should_drop_the_offset_with_it() {
    let directory = tempfile::tempdir().unwrap();
    let config = offsets_config(&directory);
    let file = format!(
        "{}/{LINK_GROUP}",
        config.get_external_group_offsets_path(1, 1, 0)
    );
    crate::offset_storage::persist_offset_with_generation(
        &DiskStorage::default(),
        &file,
        39,
        PROMOTED,
        true,
    )
    .await
    .unwrap();
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[crate::offset_storage::OFFSET_RECORD_SIZE] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    let (mut restarted, _) = recording_partition();

    crate::partition_storage::configure_consumer_offsets_with_storage(
        &DiskStorage::default(),
        &mut restarted,
        &config,
        IggyNamespace::new(1, 1, 0),
    )
    .await
    .unwrap();

    assert_eq!(restarted.external_group_offset(LINK_GROUP), None);
    assert!(!std::path::Path::new(&file).exists());
}

#[compio::test]
async fn given_a_stored_link_generation_when_a_replica_installs_the_origins_offer_should_keep_it() {
    let origin_directory = tempfile::tempdir().unwrap();
    let (mut origin, _) = recording_partition_at(0, 3);
    origin.set_partition_dir(origin_directory.path().to_string_lossy().into_owned());
    set_offset_dirs_under(&mut origin, origin_directory.path());
    assert_eq!(submit(&mut origin, link_store(1, 39, PROMOTED)).await, 0);
    let offer = origin.state_transfer_offer(&repair_config()).await.unwrap();
    let (receiver_directory, mut receiver) = transfer_receiver();

    receiver
        .install_state_transfer(
            &repair_config(),
            offer.commit_op,
            Vec::new(),
            &offer.offsets.1,
        )
        .await
        .unwrap();

    assert_eq!(receiver.external_group_offset(LINK_GROUP), Some(39));
    assert_eq!(
        receiver
            .durable_consumer_offsets
            .link_generation(LINK_GROUP),
        PROMOTED
    );
    let file = std::fs::read(
        receiver_directory
            .path()
            .join(format!("offsets/external_groups/{LINK_GROUP}")),
    )
    .unwrap();
    assert_eq!(decode_offset_generation(&file), Some(PROMOTED));
}

#[compio::test]
async fn given_the_position_of_a_replacement_shadow_when_a_replica_installs_the_origins_offer_should_keep_its_full_revision()
 {
    let origin_directory = tempfile::tempdir().unwrap();
    let (mut origin, _) = recording_partition_at(0, 3);
    origin.set_partition_dir(origin_directory.path().to_string_lossy().into_owned());
    set_offset_dirs_under(&mut origin, origin_directory.path());
    assert_eq!(submit(&mut origin, link_store(1, 5, REPLACEMENT)).await, 0);
    let offer = origin.state_transfer_offer(&repair_config()).await.unwrap();
    let (receiver_directory, mut receiver) = transfer_receiver();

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
        receiver
            .durable_consumer_offsets
            .link_generation(LINK_GROUP),
        REPLACEMENT
    );
    let file = std::fs::read(
        receiver_directory
            .path()
            .join(format!("offsets/external_groups/{LINK_GROUP}")),
    )
    .unwrap();
    assert_eq!(decode_offset_generation(&file), Some(REPLACEMENT));
    assert!(
        RECOVERED
            < receiver
                .durable_consumer_offsets
                .link_generation(LINK_GROUP),
        "the receiver would let the replaced shadow move the position back"
    );
}

#[test]
fn given_link_generations_when_a_checkpoint_round_trips_should_keep_them_under_their_own_version() {
    let linked = ConsumerOffsetsWire {
        external_groups: vec![(LINK_GROUP, 39), (LINK_GROUP + 1, 7)],
        link_generations: vec![(LINK_GROUP, PROMOTED), (LINK_GROUP + 1, REPLACEMENT)],
        ..Default::default()
    };
    let plain = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        ..linked.clone()
    };

    let encoded = linked.encode();

    assert_eq!(
        encoded[CONSUMER_OFFSETS_MAGIC.len()],
        CONSUMER_OFFSETS_LINKED_VERSION
    );
    assert_eq!(ConsumerOffsetsWire::decode(&encoded), Ok(linked));
    assert_ne!(
        plain.encode()[CONSUMER_OFFSETS_MAGIC.len()],
        CONSUMER_OFFSETS_LINKED_VERSION
    );
}

#[test]
fn given_a_link_generation_without_its_offset_or_of_zero_when_decoding_should_refuse_the_checkpoint()
 {
    for (generations, id) in [
        (vec![(LINK_GROUP + 1, PROMOTED)], LINK_GROUP + 1),
        (vec![(LINK_GROUP, LinkGeneration::NONE)], LINK_GROUP),
    ] {
        let wire = ConsumerOffsetsWire {
            external_groups: vec![(LINK_GROUP, 39)],
            link_generations: generations,
            ..Default::default()
        };

        assert_eq!(
            ConsumerOffsetsWire::decode(&wire.encode()),
            Err(ConsumerOffsetsWireError::InvalidLinkGeneration { id })
        );
    }
}

#[test]
fn given_a_later_view_or_a_newer_shadow_when_naming_the_link_generation_should_name_a_higher_one() {
    let (mut shadow, _) = recording_partition();
    shadow.set_created_revision(7);
    shadow.consensus.set_view(3);
    let deposed = shadow.link_generation();
    shadow.consensus.set_view(4);
    let promoted = shadow.link_generation();
    shadow.set_created_revision(9);
    shadow.consensus.set_view(0);
    let rebuilt = shadow.link_generation();
    shadow.set_created_revision(RECOVERED.revision);
    shadow.consensus.set_view(9);
    let recovered = shadow.link_generation();
    shadow.set_created_revision(REPLACEMENT.revision);
    shadow.consensus.set_view(0);
    let replacement = shadow.link_generation();

    assert!(deposed < promoted && promoted < rebuilt);
    assert!(rebuilt < recovered && recovered < replacement);
}
