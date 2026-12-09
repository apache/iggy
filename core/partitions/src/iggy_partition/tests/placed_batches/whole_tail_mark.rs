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

//! The mark of a manifest that says the partition may hold whole batches
//! that only the disks of its cluster hold, and the whole sends its primary
//! takes only while the store holds that mark.

use super::*;
use crate::{MANIFEST_STORE_INTERVAL, ManifestPublishOutcome};

const REFUSED: ManifestPublishOutcome = Ok(Err(iggy_object_store::ObjectStoreError::Unavailable(
    String::new(),
)));

/// A primary alone in its group that places its batches, holds none, and
/// rewrites into `store`.
async fn primary() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<iggy_object_store::MemoryStore>,
) {
    let store = Box::pin(store_with(bytes::Bytes::new())).await;
    let (directory, partition) = Box::pin(placing_primary_with(&[], &store)).await;
    (directory, partition, store)
}

/// A `geo_tiered` primary whose store holds the mark and which committed
/// one whole batch at offset 0 as op 1.
async fn tiered_primary_with_a_whole_batch(
    now: IggyTimestamp,
) -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<iggy_object_store::MemoryStore>,
) {
    let (directory, mut partition, store) = Box::pin(primary()).await;
    partition.set_places_batches(false);
    store_manifest(&mut partition, now).unwrap();
    assert_eq!(Box::pin(send_whole(&mut partition, 1)).await, None);
    partition.consensus().advance_commit_max(1);
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;
    assert!(partition.holds_unpublished_whole_batches());
    (directory, partition, store)
}

/// A `SendMessages` request of one whole batch, numbered `request`.
fn whole_request(
    partition: &IggyPartition<IggyMessageBus>,
    request: u64,
) -> Message<RoutedRequestHeader> {
    super::super::free_space::send_request(partition).transmute_header(
        |mut header, next: &mut RoutedRequestHeader| {
            header.request = request;
            *next = header;
        },
    )
}

/// Hand the primary a whole send. `None` when it took the send as its next
/// op, or the status of its refusal.
async fn send_whole(partition: &mut IggyPartition<IggyMessageBus>, request: u64) -> Option<u32> {
    let head = partition.consensus().sequencer().current_sequence();
    let (sender, answer) = consensus::oneshot_channel();
    Box::pin(partition.on_request(whole_request(partition, request), Some(sender))).await;
    if partition.consensus().sequencer().current_sequence() == head + 1 {
        return None;
    }
    Some(answer.await.unwrap().header().status)
}

fn not_accepted() -> u32 {
    IggyError::TransientNotAccepted.as_code()
}

fn after(moment: IggyTimestamp, wait: std::time::Duration) -> IggyTimestamp {
    IggyTimestamp::from(moment.as_micros() + u64::try_from(wait.as_micros()).unwrap())
}

/// The switch lands right after a store, inside the store interval. The
/// store of the mark does not wait for it, and the primary takes no whole
/// send while that store is still in flight.
#[compio::test]
async fn given_a_switch_to_geo_tiered_when_a_whole_send_arrives_before_the_store_holds_the_mark_should_refuse_it()
 {
    let (_directory, mut partition, _store) = Box::pin(primary()).await;
    let now = IggyTimestamp::now();
    let placing = store_manifest(&mut partition, now).unwrap();
    assert!(!placing.may_hold_unpublished_whole_batches);
    assert_eq!(
        Box::pin(send_whole(&mut partition, 1)).await,
        Some(not_accepted())
    );

    partition.set_places_batches(false);

    assert!(partition.may_hold_unpublished_whole_batches());
    assert!(!partition.manifest_store_held(now));
    assert!(partition.manifest_pass_due_at().unwrap().as_micros() <= now.as_micros());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 2)).await,
        Some(not_accepted())
    );
    let (id, marked, _scope) = partition.begin_manifest_publish(now).unwrap();
    assert!(marked.may_hold_unpublished_whole_batches);
    assert_eq!(
        Box::pin(send_whole(&mut partition, 3)).await,
        Some(not_accepted())
    );
    partition.finish_manifest_publish(id, &Ok(Ok(())), now);
    assert!(partition.store_marks_unpublished_whole_batches());
    assert_eq!(Box::pin(send_whole(&mut partition, 4)).await, None);
}

/// A partition of a topic created in the `geo_tiered` mode stores its first
/// manifest with the mark, before it holds any segment, and takes whole
/// sends from then on.
#[compio::test]
async fn given_a_new_geo_tiered_partition_when_its_first_manifest_is_stored_should_carry_the_mark_and_then_take_whole_sends()
 {
    let (_directory, mut partition, _store) = Box::pin(primary()).await;
    partition.set_places_batches(false);
    assert!(partition.manifest_awaits_first_pass());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 1)).await,
        Some(not_accepted())
    );

    let first = store_manifest(&mut partition, IggyTimestamp::now()).unwrap();

    assert!(first.may_hold_unpublished_whole_batches);
    assert_eq!(first.segments, []);
    assert_eq!(Box::pin(send_whole(&mut partition, 2)).await, None);
}

/// The rewrite published every whole batch, and the partition still writes
/// whole ones: the next can commit at any moment, so the mark stays.
#[compio::test]
async fn given_a_geo_tiered_partition_whose_rewrite_caught_up_when_storing_its_manifest_should_keep_the_mark()
 {
    let now = IggyTimestamp::now();
    let (_directory, mut partition, store) = Box::pin(tiered_primary_with_a_whole_batch(now)).await;
    Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    assert!(!partition.holds_unpublished_whole_batches());

    let caught_up = store_manifest(&mut partition, after(now, MANIFEST_STORE_INTERVAL)).unwrap();

    assert_eq!(caught_up.floor, Some(0));
    assert!(caught_up.may_hold_unpublished_whole_batches);
    assert!(partition.store_marks_unpublished_whole_batches());
    assert_eq!(Box::pin(send_whole(&mut partition, 2)).await, None);
}

/// After a switch to `geo`, the manifests keep the mark while a whole batch
/// waits for its rewrite. The one that lists the last whole batch clears
/// it, and from its start the primary takes no whole send, also when its
/// put fails.
#[compio::test]
async fn given_a_switch_to_geo_before_the_rewrite_caught_up_when_storing_manifests_should_clear_the_mark_only_with_the_last_whole_batch()
 {
    let now = IggyTimestamp::now();
    let (_directory, mut partition, store) = Box::pin(tiered_primary_with_a_whole_batch(now)).await;

    partition.set_places_batches(true);

    let behind = partition
        .manifest(after(now, MANIFEST_STORE_INTERVAL))
        .unwrap();
    assert_eq!(behind.floor, None);
    assert!(behind.may_hold_unpublished_whole_batches);
    Box::pin(rewrite_pass(&mut partition, &writer(&store), 100))
        .await
        .unwrap();
    let (id, cleared, _scope) = partition
        .begin_manifest_publish(after(now, MANIFEST_STORE_INTERVAL))
        .unwrap();
    assert_eq!(cleared.floor, Some(0));
    assert!(!cleared.may_hold_unpublished_whole_batches);
    assert!(!partition.store_marks_unpublished_whole_batches());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 2)).await,
        Some(not_accepted())
    );
    partition.finish_manifest_publish(id, &REFUSED, now);
    assert!(!partition.store_marks_unpublished_whole_batches());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 3)).await,
        Some(not_accepted())
    );
}

/// The put of a manifest without the mark failed, and may have replaced
/// the one with it. A switch back to `geo_tiered` stores the mark again,
/// although the last manifest stored with it lists the same.
#[compio::test]
async fn given_a_failed_store_without_the_mark_when_the_partition_writes_whole_batches_again_should_store_the_mark_again()
 {
    let (_directory, mut partition, _store) = Box::pin(primary()).await;
    let now = IggyTimestamp::now();
    partition.set_places_batches(false);
    store_manifest(&mut partition, now).unwrap();
    partition.set_places_batches(true);
    let later = after(now, MANIFEST_STORE_INTERVAL);
    let (id, cleared, _scope) = partition.begin_manifest_publish(later).unwrap();
    assert!(!cleared.may_hold_unpublished_whole_batches);
    partition.finish_manifest_publish(id, &REFUSED, later);

    partition.set_places_batches(false);

    let marked = store_manifest(&mut partition, later).unwrap();
    assert!(marked.may_hold_unpublished_whole_batches);
    assert!(partition.store_marks_unpublished_whole_batches());
}

/// A whole send admitted before the switch to `geo` may still wait in the
/// request queue, not journaled yet. The mark stays until it is.
#[compio::test]
async fn given_a_whole_send_in_the_request_queue_when_the_partition_places_should_keep_the_mark() {
    let (_directory, partition, _store) = Box::pin(primary()).await;
    assert!(!partition.may_hold_unpublished_whole_batches());
    let placed = placed_client_request(&partition, 1, 1);
    partition
        .consensus()
        .push_queued_request(consensus::RequestEntry::new(placed))
        .unwrap();
    assert!(!partition.may_hold_unpublished_whole_batches());

    let whole = whole_request(&partition, 2);
    partition
        .consensus()
        .push_queued_request(consensus::RequestEntry::new(whole))
        .unwrap();

    assert!(partition.may_hold_unpublished_whole_batches());
    assert!(
        partition
            .manifest(IggyTimestamp::now())
            .unwrap()
            .may_hold_unpublished_whole_batches
    );
}

/// The store may hold a manifest of the view before, or one that a deposed
/// primary's late put left there, so a new primary takes no whole send
/// before its own manifest with the mark is stored.
#[compio::test]
async fn given_a_new_view_of_a_geo_tiered_partition_when_a_whole_send_arrives_before_its_first_manifest_should_refuse_it()
 {
    let now = IggyTimestamp::now();
    let (_directory, mut partition, _store) =
        Box::pin(tiered_primary_with_a_whole_batch(now)).await;

    super::super::manifest_publish::regain_primacy(&mut partition);

    assert!(partition.manifest_awaits_first_pass());
    assert!(!partition.store_marks_unpublished_whole_batches());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 2)).await,
        Some(not_accepted())
    );
    let first = store_manifest(&mut partition, now).unwrap();
    assert!(first.may_hold_unpublished_whole_batches);
    assert_eq!(Box::pin(send_whole(&mut partition, 3)).await, None);
}
