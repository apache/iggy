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
use crate::{MANIFEST_STORE_INTERVAL, ManifestPublishOutcome, ManifestPublisher};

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
    let (id, marked, _, _scope) = partition.begin_manifest_publish(now).unwrap();
    assert!(marked.may_hold_unpublished_whole_batches);
    assert_eq!(
        Box::pin(send_whole(&mut partition, 3)).await,
        Some(not_accepted())
    );
    partition.finish_manifest_publish(
        id,
        &Ok(Ok(crate::ManifestPublished::Stored { etag: None })),
        now,
    );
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
    let (id, cleared, _, _scope) = partition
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
    let (id, cleared, _, _scope) = partition.begin_manifest_publish(later).unwrap();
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

/// A store in which another writer stores the manifest, one of the same
/// view a moment older, before each of the next `races` puts, so each of
/// those fails its condition.
struct Raced {
    store: Rc<iggy_object_store::MemoryStore>,
    races: std::cell::Cell<u32>,
}

impl iggy_object_store::ObjectStore for Raced {
    async fn put(
        &self,
        key: &str,
        body: iggy_object_store::PutBody,
        options: &iggy_object_store::PutOptions,
    ) -> Result<iggy_object_store::PutOutcome, iggy_object_store::ObjectStoreError> {
        let bytes = iggy_object_store::read_body(body).await?;
        if self.races.get() > 0 {
            self.races.set(self.races.get() - 1);
            let mut older = iggy_object_store::PartitionManifest::decode(&bytes).unwrap();
            older.published_at -= 1;
            self.store
                .put(
                    key,
                    iggy_object_store::PutBody::from_bytes(older.encode()),
                    &iggy_object_store::PutOptions::default(),
                )
                .await?;
        }
        self.store
            .put(key, iggy_object_store::PutBody::from_bytes(bytes), options)
            .await
    }

    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError> {
        self.store.get_range(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<iggy_object_store::ObjectMeta, iggy_object_store::ObjectStoreError> {
        self.store.head(key).await
    }

    async fn delete(
        &self,
        keys: &[String],
    ) -> Result<iggy_object_store::DeleteOutcome, iggy_object_store::ObjectStoreError> {
        self.store.delete(keys).await
    }

    async fn list(
        &self,
        request: &iggy_object_store::ListRequest<'_>,
    ) -> Result<iggy_object_store::ListPage, iggy_object_store::ObjectStoreError> {
        self.store.list(request).await
    }
}

/// After a switch to `geo_tiered`, every put of the publish that carries
/// the mark fails its condition, so the publish fails: the primary takes no
/// whole send. Its retry stores the mark by a conditional put that
/// succeeds, and only then does the primary take one.
#[compio::test]
async fn given_a_mark_whose_conditional_puts_fail_when_a_whole_send_arrives_should_refuse_it_until_one_succeeds()
 {
    let (_directory, mut partition, store) = Box::pin(primary()).await;
    let raced = Raced {
        store: Rc::clone(&store),
        races: std::cell::Cell::new(crate::MANIFEST_PUT_ATTEMPTS),
    };
    let publisher = crate::ExecutorManifestPublisher::new(
        iggy_object_store::InlineTierExecutor::new(raced),
        super::super::remote_poll::layout(),
    );
    let now = IggyTimestamp::now();
    store_manifest(&mut partition, now).unwrap();
    partition.set_places_batches(false);

    let (id, marked, base, scope) = partition.begin_manifest_publish(now).unwrap();
    assert!(marked.may_hold_unpublished_whole_batches);
    let outcome = publisher.publish(marked, base, scope).await;
    partition.finish_manifest_publish(id, &outcome, now);

    assert!(
        matches!(
            outcome,
            Ok(Err(
                iggy_object_store::ObjectStoreError::PreconditionFailed { .. }
            ))
        ),
        "{outcome:?}"
    );
    assert!(!partition.store_marks_unpublished_whole_batches());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 1)).await,
        Some(not_accepted())
    );
    let retry_at = partition.manifest_pass_due_at().unwrap();
    assert!(
        retry_at.as_micros() > now.as_micros(),
        "the backoff applies"
    );

    let (id, marked, base, scope) = partition.begin_manifest_publish(retry_at).unwrap();
    assert_eq!(base, crate::ManifestBase::Unread);
    let outcome = publisher.publish(marked, base, scope).await;
    partition.finish_manifest_publish(id, &outcome, retry_at);

    assert!(
        matches!(outcome, Ok(Ok(crate::ManifestPublished::Stored { .. }))),
        "{outcome:?}"
    );
    assert!(partition.store_marks_unpublished_whole_batches());
    assert_eq!(Box::pin(send_whole(&mut partition, 2)).await, None);
}

/// A primary that finds a manifest of a later view stores nothing, and its
/// view never takes a whole send.
#[compio::test]
async fn given_a_deposed_primary_when_a_whole_send_arrives_should_refuse_it() {
    let (_directory, mut partition, store) = Box::pin(primary()).await;
    let now = IggyTimestamp::now();
    partition.set_places_batches(false);
    let (id, marked, base, scope) = partition.begin_manifest_publish(now).unwrap();
    let newer = iggy_object_store::PartitionManifest {
        writer: iggy_object_store::ManifestWriter {
            cluster_uid: 0,
            view: partition.consensus().view() + 1,
        },
        ..marked.clone()
    };
    iggy_object_store::ObjectStore::put(
        &*store,
        &super::super::remote_poll::layout().manifest_key(&marked.prefix),
        iggy_object_store::PutBody::from_bytes(newer.encode()),
        &iggy_object_store::PutOptions::default(),
    )
    .await
    .unwrap();
    let publisher = crate::ExecutorManifestPublisher::new(
        iggy_object_store::InlineTierExecutor::new(SharedStore(Rc::clone(&store))),
        super::super::remote_poll::layout(),
    );

    let outcome = publisher.publish(marked, base, scope).await;
    partition.finish_manifest_publish(id, &outcome, now);

    assert!(
        matches!(outcome, Ok(Ok(crate::ManifestPublished::Deposed { .. }))),
        "{outcome:?}"
    );
    assert!(!partition.store_marks_unpublished_whole_batches());
    assert!(partition.begin_manifest_publish(now).is_none());
    assert_eq!(
        Box::pin(send_whole(&mut partition, 1)).await,
        Some(not_accepted())
    );
}
