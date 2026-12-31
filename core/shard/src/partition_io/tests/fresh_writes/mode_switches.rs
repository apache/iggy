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

use super::caps::{replace_partition, submit_send_of};
use super::*;
use crate::ConsumerAttachment;
use crate::send_routes::SendRoute;
use consensus::build_reply_message_with;
use iggy_common::IggyError;
use metadata::impls::metadata::StreamsFrontend;
use partitions::ExecutorManifestPublisher;

/// Give `owner` a store for the manifests of its partitions, which a
/// primary must have stored with the mark before it takes a whole send.
fn give_publisher(owner: &IoTestShard) {
    owner.set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
        InlineTierExecutor::new(MemoryStore::new()),
        layout(),
    ))));
}

/// Switch the partition `stuck` to placing its batches or not, as its
/// reconciler does when the topic's mode changes, with the manifest store
/// it asks for. It keeps the long-term log either way.
fn switch_partition(owner: &IoTestShard, stuck: IggyNamespace, places_batches: bool) {
    let partitions = owner.plane.partitions();
    let partition = partitions.get_mut_by_ns(&stuck).unwrap();
    partition.set_places_batches(true);
    partition.set_places_batches(places_batches);
    let created_revision = partition.created_revision();
    owner.request_publish_manifest(stuck, created_revision, IggyTimestamp::now());
}

/// [`switch_partition`] for the partition [`namespace`].
fn switch(owner: &IoTestShard, places_batches: bool) {
    switch_partition(owner, namespace(), places_batches);
}

/// Whether the store holds the mark of a manifest of the partition `stuck`,
/// which its primary stores at once after a switch to `geo_tiered`.
fn takes_whole_sends(owner: &IoTestShard, stuck: IggyNamespace) -> bool {
    owner
        .plane
        .partitions()
        .get_by_ns(&stuck)
        .unwrap()
        .store_marks_unpublished_whole_batches()
}

/// One past the last offset the partition [`namespace`] committed. Its
/// first op is a send.
fn committed_end(owner: &IoTestShard) -> u64 {
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    if partition.consensus().commit_min() == 0 {
        0
    } else {
        partition.offset.load(std::sync::atomic::Ordering::Acquire) + 1
    }
}

/// Whether the batch at `offset` of the partition [`namespace`] is placed,
/// by the shape of the segment that holds it.
fn placed_at(owner: &IoTestShard, offset: u64) -> bool {
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    partition
        .log
        .segments()
        .iter()
        .rev()
        .find(|segment| segment.start_offset <= offset)
        .unwrap()
        .holds_placed
}

/// The topic switches to `geo_tiered` while a send waits for its upload.
/// The sends after the switch wait for it and then go to the partition
/// with their messages, in the order they came, so none overtakes it and
/// the steady stream of them never goes through the store.
#[compio::test]
async fn given_a_send_waiting_for_its_upload_when_the_partition_stops_placing_should_hold_later_sends_until_it_commits()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    let answers = pumped(&owner, async {
        let placed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let second = submit_send(&owner, 2, 100);
        let third = submit_send(&owner, 3, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;
        assert_eq!(committed_end(&owner), 0);

        uploader.settle(0, true);
        until(&owner, |owner| committed_end(owner) == 3).await;
        assert!(!owner.holds_routed_sends());
        [placed, second, third]
    })
    .await;

    for answer in &answers {
        assert_eq!(status(answer), 0);
    }
    assert_eq!(uploader.started(), 1, "no later send went to the store");
    assert!(placed_at(&owner, 0));
    assert!(!placed_at(&owner, 1));
    assert!(!placed_at(&owner, 2));
}

/// A placed send at 0 and a direct one at 1, and the partition places
/// again. Its first placed send is held, not refused, until the rewrite
/// the shard starts at once and a stored manifest list the whole batch, and
/// the object of that send claims where
/// it commits, 2, not the 1 the shard expected before the direct send took
/// it.
#[compio::test]
async fn given_a_direct_send_between_placed_ones_when_the_partition_places_again_should_hold_the_next_and_claim_where_it_commits()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    give_publisher(&owner);
    let store = executor.0.store();

    let (held, last) = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_end(owner) == 1).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let _direct = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_end(owner) == 2).await;
        switch(&owner, true);
        let held = submit_send(&owner, 3, 100);
        until(&owner, |owner| committed_end(owner) == 3).await;
        let last = submit_send(&owner, 4, 100);
        until(&owner, |owner| committed_end(owner) == 4).await;
        (held, last)
    })
    .await;

    assert_eq!(status(&held), 0);
    assert_eq!(status(&last), 0);
    assert!(placed_at(&owner, 2));
    let mut keys = store.keys();
    keys.sort();
    let mut claims = Vec::new();
    for key in keys {
        let Some(id) = layout().parse_fresh_key(&key) else {
            continue;
        };
        let size = store.head(&key).await.unwrap().size;
        let bytes = store.get_range(&key, 0..size).await.unwrap().bytes;
        let index = FreshIndex::decode(&bytes, FreshObjectId::from_raw(id)).unwrap();
        claims.extend(
            index
                .partition(namespace().inner())
                .filter(|row| row.batch_count > 0)
                .map(|row| row.claimed_first_offset),
        );
    }
    assert_eq!(claims, [0, 2, 3]);
}

/// The partition places again while a send that went to it with its
/// messages is not answered. The next send waits here, so it cannot commit
/// before the one it came after.
#[compio::test]
async fn given_an_unanswered_direct_send_when_the_partition_places_again_should_hold_the_next_send()
{
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    let stuck = stuck_partition(&owner);
    switch_partition(&owner, stuck, false);

    pumped(&owner, async {
        until(&owner, |owner| takes_whole_sends(owner, stuck)).await;
        let direct = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |owner| {
            let partition = owner.plane.partitions().get_by_ns(&stuck).unwrap();
            partition.consensus().sequencer().current_sequence() == 1
        })
        .await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&stuck)
            .unwrap()
            .set_places_batches(true);
        let held = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;
        assert!(held.is_empty() && direct.is_empty());
        assert_eq!(committed(&owner, stuck), 0);
    })
    .await;
}

/// The answer to `answer`, once it is there, is the not accepted one.
fn not_accepted(answer: &Receiver<Option<Message<GenericHeader>>>) -> bool {
    status(answer) == iggy_common::IggyError::TransientNotAccepted.as_code()
}

/// The topic switches to `geo_tiered` while a send waits for its upload,
/// and the store fails it on every attempt. The sends held behind it are
/// answered as not accepted with it: one that went on would commit ahead of
/// the send its producer sends again.
#[compio::test]
async fn given_sends_held_behind_an_upload_when_the_upload_fails_should_answer_them_as_not_accepted()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    let answers = pumped(&owner, async {
        let placed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let second = submit_send(&owner, 2, 100);
        let third = submit_send(&owner, 3, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;

        for attempt in 0..2 {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == attempt + 2).await;
        }
        uploader.settle(2, false);
        until(&owner, |_| {
            !placed.is_empty() && !second.is_empty() && !third.is_empty()
        })
        .await;
        assert!(!owner.holds_routed_sends());
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(committed_end(&owner), 0);
        [placed, second, third]
    })
    .await;

    for answer in &answers {
        assert!(not_accepted(answer));
    }
}

/// Sends held after a switch count against the shard's cap of pending
/// bytes, with the sends that wait for the store. A placed send to another
/// partition past the cap is answered as not accepted, and so is one more
/// held send. The held ones still commit once the upload is stored.
#[compio::test]
async fn given_sends_held_after_a_switch_when_the_shard_is_at_its_cap_should_refuse_further_sends()
{
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let other = place_other_partition(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);

    let (refused_elsewhere, refused_held, held) = pumped(&owner, async {
        let placed = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let staged = owner.fresh_pending_bytes_total();
        let held = [submit_send(&owner, 2, 100), submit_send(&owner, 3, 100)];
        until(&owner, |owner| owner.fresh_pending_bytes_total() > staged).await;
        until(&owner, |owner| {
            owner.fresh_writes.routes.held_bytes() > 0
                && owner.fresh_pending_bytes_total()
                    == staged + owner.fresh_writes.routes.held_bytes()
        })
        .await;
        let pending = owner.fresh_pending_bytes_total();
        assert!(pending > staged);
        owner.set_fresh_pending_bytes(pending, u64::MAX);

        let refused_elsewhere = submit_send_to(&owner, other, 4, 100);
        let refused_held = submit_send(&owner, 5, 100);
        until(&owner, |_| {
            !refused_elsewhere.is_empty() && !refused_held.is_empty()
        })
        .await;
        assert_eq!(owner.fresh_pending_bytes_total(), pending);

        uploader.settle(0, true);
        until(&owner, |owner| committed_end(owner) == 3).await;
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(status(&placed), 0);
        (refused_elsewhere, refused_held, held)
    })
    .await;

    assert!(not_accepted(&refused_elsewhere));
    assert!(not_accepted(&refused_held));
    for answer in &held {
        assert_eq!(status(answer), 0);
    }
    assert_eq!(owner.metrics().fresh_cap_denials_value(), (0, 2));
}

/// The partition leaves its view while a send waits for its upload and a
/// later one waits behind it. The upload is stored, but the partition no
/// longer takes the send, and both are answered as not accepted: none
/// waits here for a view that never comes back to this replica.
#[compio::test]
async fn given_sends_held_behind_an_upload_when_the_partition_leaves_its_view_should_answer_them_all()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let answers = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let placed = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        switch_partition(&owner, stuck, false);
        until(&owner, |owner| takes_whole_sends(owner, stuck)).await;
        let held = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;

        owner
            .on_start_view_change(start_view_change(stuck, 2))
            .await;
        until(&owner, |owner| {
            !owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .consensus()
                .is_normal()
        })
        .await;
        uploader.settle(0, true);
        until(&owner, |_| !placed.is_empty() && !held.is_empty()).await;
        assert!(!owner.holds_routed_sends());
        assert_eq!(committed(&owner, stuck), 0);
        [placed, held]
    })
    .await;

    for answer in &answers {
        assert!(not_accepted(answer));
    }
}

/// A send waits for its upload while its partition leads view 0. The
/// partition leaves the view and leads view 2, and no tick of the fresh
/// writes runs between, as on a shard that stalled. Another primary may have
/// committed later sends in view 1, so the send is answered as not accepted
/// and does not go to its partition behind them.
#[compio::test]
async fn given_a_send_staged_in_an_earlier_view_when_its_partition_leads_again_should_refuse_it() {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);
    let consensus = || {
        owner
            .plane
            .partitions()
            .get_by_ns(&stuck)
            .unwrap()
            .consensus()
    };

    let late = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let late = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        assert_eq!(consensus().view(), 0);
        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(late.is_empty(), "nothing answered the send in between");

        uploader.settle(0, true);
        until(&owner, |owner| owner.metrics().fresh_load_value().3 == 0).await;
        late
    })
    .await;

    assert_eq!(
        consensus().sequencer().current_sequence(),
        0,
        "the send staged in view 0 went to its partition in view {RETURN_VIEW}"
    );
    assert!(not_accepted(&late));
}

/// A send waits for its upload while its partition leads view 0. The
/// partition leads view 2, and a send of that view comes before any tick of
/// the fresh writes, while the upload still runs. The send of view 0 is
/// answered as not accepted, and the one of view 2 goes to its partition
/// once its own upload is stored: it does not wait behind the earlier one.
#[compio::test]
async fn given_a_send_staged_in_an_earlier_view_when_a_send_of_the_new_view_arrives_should_refuse_only_the_earlier_one()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let (earlier, later) = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let earlier = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;

        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(earlier.is_empty(), "nothing answered the send in between");
        // Handed over as the pump hands over the frame of a send.
        let request = sized_send_request(stuck, 2, 100);
        assert_eq!(owner.route_send(request.header()), SendRoute::Place);
        let (reply, later) = channel(1);
        assert!(!owner.offer_routed_fresh_send(request, reply, None));
        until(&owner, |_| uploader.started() == 2).await;

        uploader.settle(0, true);
        until(&owner, |_| !earlier.is_empty()).await;
        uploader.settle(1, true);
        until(&owner, |owner| {
            prepared(owner, stuck) == 1 || !later.is_empty()
        })
        .await;
        (earlier, later)
    })
    .await;

    assert!(not_accepted(&earlier));
    assert!(
        later.is_empty(),
        "the send of view {RETURN_VIEW} was refused"
    );
    assert_eq!(prepared(&owner, stuck), 1);
}

/// A send waits for its upload while its partition leads view 0, and the
/// partition leads view 2. A send of that view comes while the upload still
/// runs, and the send of view 0 is answered as not accepted. The object that
/// holds its messages stays in memory until its upload ends, so its bytes
/// count against the cap of the shard and the share of the partition until
/// then.
#[compio::test]
async fn given_a_send_of_an_earlier_view_refused_while_its_object_uploads_when_sends_come_should_count_its_bytes_until_the_upload_ends()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let earlier = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let one_send = owner.fresh_pending_bytes(stuck);
        assert!(one_send.0 > 0);

        lead_again(&owner, stuck, RETURN_VIEW).await;
        let request = sized_send_request(stuck, 2, 100);
        assert_eq!(owner.route_send(request.header()), SendRoute::Place);
        assert!(not_accepted(&earlier));
        assert_eq!(
            owner.fresh_pending_bytes(stuck),
            one_send,
            "the object of the refused send still uploads"
        );
        let (reply, later) = channel(1);
        assert!(!owner.offer_routed_fresh_send(request, reply, None));
        until(&owner, |_| uploader.started() == 2).await;
        assert_eq!(
            owner.fresh_pending_bytes(stuck),
            (2 * one_send.0, 2 * one_send.1)
        );

        uploader.settle(0, true);
        until(&owner, |owner| owner.fresh_pending_bytes(stuck) == one_send).await;
        uploader.settle(1, true);
        until(&owner, |owner| {
            prepared(owner, stuck) == 1 && owner.fresh_pending_bytes(stuck) == (0, 0)
        })
        .await;
        assert!(
            later.is_empty(),
            "the send of view {RETURN_VIEW} waits to commit"
        );
    })
    .await;
}

/// A send waits in the open window while its partition leads view 0, and
/// the partition leads view 2 before the window is sealed. The send never
/// goes to its partition, so the object must not hold it: sealed under view
/// 2, its batch would claim offsets of that view, which an origin recovery
/// adopts. It is answered as not accepted when the window is sealed.
#[compio::test]
async fn given_a_send_in_the_window_from_an_earlier_view_when_the_window_is_sealed_should_leave_it_out()
 {
    const RETURN_VIEW: u32 = 2;
    let large = usize::try_from(FRESH_OBJECT_BYTES).unwrap() + 1024;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let earlier = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        // It holds the only upload slot, so the next send waits in the window.
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        let earlier = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, |owner| owner.metrics().fresh_load_value().3 == 2).await;

        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(earlier.is_empty(), "nothing answered the send in between");
        // A send that does not fit beside it seals the window, handed over
        // as the pump hands over the frame of a send.
        let request = sized_send_request(namespace(), 3, large);
        assert_eq!(owner.route_send(request.header()), SendRoute::Place);
        let (reply, _large) = channel(1);
        assert!(!owner.offer_routed_fresh_send(request, reply, None));
        assert!(
            !earlier.is_empty(),
            "the window was sealed with the send of view 0 in it"
        );

        uploader.settle(0, true);
        until(&owner, |_| uploader.started() == 2).await;
        uploader.settle(1, true);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        earlier
    })
    .await;

    assert!(not_accepted(&earlier));
    for key in uploader.store().keys() {
        let Some(id) = layout().parse_fresh_key(&key) else {
            continue;
        };
        let size = uploader.store().head(&key).await.unwrap().size;
        let bytes = uploader
            .store()
            .get_range(&key, 0..size)
            .await
            .unwrap()
            .bytes;
        let index = FreshIndex::decode(&bytes, FreshObjectId::from_raw(id)).unwrap();
        assert!(
            index.partition(stuck.inner()).is_none(),
            "an object holds the send of view 0"
        );
    }
}

/// A send waits for its upload while its partition leads view 0. The
/// partition leads view 2, a send of that view answers the earlier one and
/// waits for an upload of its own, and then the store fails the first
/// upload for good. That object no longer holds a send of the partition, so
/// the send of view 2 is not answered with it, and goes to its partition
/// once its own upload is stored.
#[compio::test]
async fn given_an_upload_of_an_earlier_view_when_it_fails_after_a_send_of_the_new_view_should_keep_that_send()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let later = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let earlier = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;

        lead_again(&owner, stuck, RETURN_VIEW).await;
        // Handed over as the pump hands over the frame of a send.
        let request = sized_send_request(stuck, 2, 100);
        assert_eq!(owner.route_send(request.header()), SendRoute::Place);
        let (reply, later) = channel(1);
        assert!(!owner.offer_routed_fresh_send(request, reply, None));
        assert!(not_accepted(&earlier));
        until(&owner, |_| uploader.started() == 2).await;

        // Every attempt at the first object fails, the retries included.
        uploader.settle(0, false);
        until(&owner, |_| uploader.started() == 3).await;
        uploader.settle(2, false);
        until(&owner, |_| uploader.started() == 4).await;
        uploader.settle(3, false);
        until(&owner, |owner| owner.metrics().fresh_uploads_value().1 == 1).await;
        assert!(
            later.is_empty(),
            "the failed object took the send of view {RETURN_VIEW} with it"
        );

        uploader.settle(1, true);
        until(&owner, |owner| {
            prepared(owner, stuck) == 1 || !later.is_empty()
        })
        .await;
        later
    })
    .await;

    assert!(
        later.is_empty(),
        "the send of view {RETURN_VIEW} was refused"
    );
    assert_eq!(prepared(&owner, stuck), 1);
}

/// A send waits for its upload while its partition leads view 0, and the
/// partition stops placing its batches and leads view 2. A send of that
/// view goes to the partition at once, with its messages: the send of view
/// 0 is answered as not accepted, so nothing is left to wait behind.
#[compio::test]
async fn given_a_send_staged_in_an_earlier_view_when_the_partition_stops_placing_should_not_hold_a_send_of_the_new_view()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let earlier = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&stuck)
            .unwrap()
            .set_places_batches(false);

        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(earlier.is_empty(), "nothing answered the send in between");
        let later = sized_send_request(stuck, 2, 100);
        assert_eq!(owner.route_send(later.header()), SendRoute::Direct);
        assert!(not_accepted(&earlier));
        uploader.settle(0, true);
    })
    .await;
}

/// Make the partition `stuck`, which leads an earlier view, leave it and
/// lead `view`. Nothing here waits, so the pump runs no tick and no event
/// until the partition leads again, as on a shard that stalled.
async fn lead_again(owner: &IoTestShard, stuck: IggyNamespace, view: u32) {
    campaign(owner, stuck, view).await;
    win_campaign(owner, stuck, view).await;
}

/// Make the partition `stuck` leave the view it leads for `view`, whose
/// primary it is, and wait for the vote of the other replica.
async fn campaign(owner: &IoTestShard, stuck: IggyNamespace, view: u32) {
    owner
        .on_start_view_change(start_view_change(stuck, view))
        .await;
    let partitions = owner.plane.partitions();
    let consensus = partitions.get_by_ns(&stuck).unwrap().consensus();
    assert!(consensus.view() == view && consensus.is_primary() && !consensus.is_normal());
}

/// Give the partition `stuck`, which [`campaign`]s for `view`, the vote of
/// the other replica, which holds every op the partition prepared, so it
/// leads `view`.
async fn win_campaign(owner: &IoTestShard, stuck: IggyNamespace, view: u32) {
    let leads = || {
        let partitions = owner.plane.partitions();
        let consensus = partitions.get_by_ns(&stuck).unwrap().consensus();
        consensus.view() == view && consensus.is_primary() && consensus.is_normal()
    };
    let committed = committed(owner, stuck);
    let head = prepared(owner, stuck);
    let uncommitted: Vec<PrepareHeader> = {
        let partitions = owner.plane.partitions();
        let journal = &partitions.get_by_ns(&stuck).unwrap().log.journal().inner;
        (committed + 1..=head)
            .rev()
            .map(|op| journal.header_by_op(op).unwrap())
            .collect()
    };
    let bodies = (1u128 << uncommitted.len()) - 1;
    let suffix = DvcSuffix::new(uncommitted, 0, bodies);
    let vote = do_view_change_suffix(stuck, 1, view, 0, head, &suffix).transmute_header(
        |old, header: &mut DoViewChangeHeader| {
            *header = old;
            header.commit = committed;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.seal();
        },
    );
    owner.on_message(MessageBag::DoViewChange(vote)).await;
    let mut scratch = Vec::new();
    for _ in 0..8 {
        if leads() {
            break;
        }
        assert!(owner.tick_partitions(&mut scratch).await.is_none());
    }
    assert!(leads(), "the partition leads view {view}");
}

/// The ops the partition `stuck` prepared.
fn prepared(owner: &IoTestShard, stuck: IggyNamespace) -> u64 {
    owner
        .plane
        .partitions()
        .get_by_ns(&stuck)
        .unwrap()
        .consensus()
        .sequencer()
        .current_sequence()
}

/// A send waits for its upload while its partition leads view 0, and the
/// partition stops placing its batches, so the next send waits here behind
/// it. The partition leads view 2 before the pump lets the next send go,
/// so it is answered as not accepted while the upload still runs, and
/// never prepares.
#[compio::test]
async fn given_a_send_held_behind_an_upload_in_an_earlier_view_when_its_partition_leads_again_should_refuse_it()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let (staged, held) = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let staged = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&stuck)
            .unwrap()
            .set_places_batches(false);
        let held = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;

        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(held.is_empty(), "nothing answered the send in between");
        until(&owner, |_| !held.is_empty()).await;
        assert!(staged.is_empty(), "the upload still runs");
        assert!(!owner.holds_routed_sends());
        uploader.settle(0, true);
        until(&owner, |_| !staged.is_empty()).await;
        (staged, held)
    })
    .await;

    assert!(not_accepted(&held));
    assert!(not_accepted(&staged));
    assert_eq!(
        prepared(&owner, stuck),
        0,
        "a send of view 0 prepared in view {RETURN_VIEW}"
    );
}

/// A send that went to the partition with its messages before a switch to
/// `geo` is not answered yet, so the next send would wait here behind it.
/// That send arrives while the replica campaigns for view 2, which it would
/// lead. It does not lead the partition then, and another primary may still
/// commit later sends in view 1, so the send is answered at once and never
/// goes to the partition in view 2.
#[compio::test]
async fn given_a_send_that_arrives_while_its_partition_campaigns_when_the_campaign_wins_should_not_place_it()
 {
    const CAMPAIGN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);

    let late = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let unanswered_direct = owner.count_direct_send(stuck);
        assert!(unanswered_direct.is_some());

        campaign(&owner, stuck, CAMPAIGN_VIEW).await;
        let late = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |owner| {
            owner.holds_routed_sends() || !late.is_empty()
        })
        .await;
        win_campaign(&owner, stuck, CAMPAIGN_VIEW).await;
        drop(unanswered_direct);
        until(&owner, |owner| {
            !late.is_empty() || prepared(owner, stuck) > 0
        })
        .await;
        late
    })
    .await;

    assert_eq!(
        prepared(&owner, stuck),
        0,
        "a send that arrived during the campaign prepared in view {CAMPAIGN_VIEW}"
    );
    assert_ne!(status(&late), 0);
}

/// A placed send prepares in view 0 and is answered at the view change,
/// and the log of view 2, which this copy leads, holds its prepare. Until
/// the op commits, the journal of the copy holds the prepare, so every
/// sweep finds its object named, past the grace too.
#[compio::test]
async fn given_a_placed_send_prepared_before_a_view_change_when_sweeps_run_before_it_commits_should_keep_its_object()
 {
    const NEXT_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    owner.set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
        executor.clone(),
        layout(),
    ))));
    let stuck = place_stuck_partition(&owner);
    switch_partition(&owner, stuck, true);
    let now = IggyTimestamp::now();

    let objects = pumped(&owner, async {
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&stuck)
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let send = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |owner| prepared(owner, stuck) == 1).await;
        let objects = fresh_objects(store);
        assert_eq!(objects.len(), 1);

        lead_again(&owner, stuck, NEXT_VIEW).await;
        until(&owner, |_| !send.is_empty()).await;
        assert!(owner.fresh_writes.awaited_objects().is_empty());
        assert_eq!((prepared(&owner, stuck), committed(&owner, stuck)), (1, 0));

        sweep(&owner, now).await;
        assert_eq!(owner.metrics().fresh_objects_unnamed_value(), 0);
        sweep(&owner, past_grace(now)).await;
        objects
    })
    .await;

    assert_eq!(owner.metrics().fresh_objects_unnamed_value(), 0);
    assert_eq!(owner.metrics().fresh_sweeps_held_value(), 0);
    assert_eq!(owner.fresh_sweeps_settled(), 2);
    assert_eq!(committed(&owner, stuck), 0);
    assert_eq!(fresh_objects(store), objects);
}

/// A send of view 0 waits behind a whole batch that no stored manifest
/// lists. The partition leads view 2, and the next send, of view 2, comes
/// before any tick of the fresh writes and waits behind that batch too. The
/// send of view 0 is answered as not accepted, and the one of view 2 waits
/// on alone: it did not arrive behind a send of an earlier view.
#[compio::test]
async fn given_a_send_held_behind_a_whole_batch_in_an_earlier_view_when_a_send_of_the_new_view_arrives_should_refuse_only_the_earlier_one()
 {
    const RETURN_VIEW: u32 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(unpublished_owner(directory.path())).await;
    let stuck = stuck_partition(&owner);
    switch_partition(&owner, stuck, false);
    let waits_for_whole_tail = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&stuck)
            .unwrap()
            .waits_for_whole_tail_publish()
    };

    let (earlier, later) = pumped(&owner, async {
        until(&owner, |owner| takes_whole_sends(owner, stuck)).await;
        let direct = submit_send_to(&owner, stuck, 1, 100);
        until(&owner, |owner| prepared(owner, stuck) == 1).await;
        acknowledge(&owner, stuck, 1..=1).await;
        until(&owner, |_| !direct.is_empty()).await;
        assert_eq!(status(&direct), 0);
        switch_partition(&owner, stuck, true);
        until(&owner, waits_for_whole_tail).await;
        let earlier = submit_send_to(&owner, stuck, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(stuck).len() == 1
        })
        .await;

        lead_again(&owner, stuck, RETURN_VIEW).await;
        assert!(waits_for_whole_tail(&owner));
        // Handed over as the pump hands over the frame of a send.
        let request = sized_send_request(stuck, 3, 100);
        assert_eq!(owner.route_send(request.header()), SendRoute::Place);
        let (reply, later) = channel(1);
        assert!(!owner.offer_routed_fresh_send(request, reply, None));
        until(&owner, |_| !earlier.is_empty()).await;
        assert!(
            later.is_empty(),
            "the send of view {RETURN_VIEW} was refused"
        );
        assert_eq!(owner.delayed_fresh_send_sizes(stuck).len(), 1);
        (earlier, later)
    })
    .await;

    assert!(not_accepted(&earlier));
    assert!(later.is_empty());
}

/// A vote of the other replica of `partition`'s group for `view`. Two views
/// past the primary's, it shows that the replica left the view, so the
/// primary joins the vote.
fn start_view_change(
    partition: IggyNamespace,
    view: u32,
) -> Message<iggy_binary_protocol::StartViewChangeHeader> {
    Message::<iggy_binary_protocol::StartViewChangeHeader>::new(size_of::<
        iggy_binary_protocol::StartViewChangeHeader,
    >())
    .transmute_header(
        |_, header: &mut iggy_binary_protocol::StartViewChangeHeader| {
            header.command = iggy_binary_protocol::Command::StartViewChange;
            header.size =
                u32::try_from(size_of::<iggy_binary_protocol::StartViewChangeHeader>()).unwrap();
            header.cluster = 1;
            header.group = partition.inner();
            header.replica = 1;
            header.view = view;
            header.seal();
        },
    )
}

/// The partition no longer places its batches, and its long-term backlog
/// passed the limit while the rewrite does not end. Its sends go to it with
/// their messages after the delay the backlog asks for, and past twice the
/// limit they are answered as not accepted, so its local disk stops growing.
#[compio::test]
async fn given_a_partition_that_does_not_place_when_its_backlog_passes_the_limit_should_delay_and_then_refuse_its_sends()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(0);
    switch(&owner, false);

    let (delayed, refused) = pumped(&owner, async {
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_end(owner) == 1).await;
        assert_eq!(status(&first), 0);
        owner.request_rewrite_segments(namespace(), staged_revision(&owner));
        let backlog = |owner: &IoTestShard| {
            owner
                .plane
                .partitions()
                .get_by_ns(&namespace())
                .unwrap()
                .long_term_backlog()
        };
        until(&owner, |owner| backlog(owner).is_some()).await;
        let backlog = backlog(&owner).unwrap();
        assert!(backlog > 2);

        owner.set_long_term_backlog_limit(backlog - 1);
        let sent = owner.bus.monotonic_micros();
        let delayed = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.metrics().long_term_backlog_value().1 == 1
        })
        .await;
        assert!(owner.holds_routed_sends(), "held, not handed over");
        assert_eq!(committed_end(&owner), 1);
        until(&owner, |owner| committed_end(owner) == 2).await;
        // Released while the backlog still sits between one and two limits, the
        // send is counted once, on arrival. Rechecking the refusal bound as it
        // leaves must not record a second delayed send for the same send.
        assert_eq!(owner.metrics().long_term_backlog_value().1, 1);
        let waited = Duration::from_micros(owner.bus.monotonic_micros() - sent);
        assert!(
            waited >= crate::rewrite_pacing::BACKLOG_DELAY_MIN,
            "{waited:?}"
        );

        owner.set_long_term_backlog_limit(1);
        let refused = submit_send(&owner, 3, 100);
        until(&owner, |_| !refused.is_empty()).await;
        assert_eq!(committed_end(&owner), 2);
        (delayed, refused)
    })
    .await;

    assert_eq!(status(&delayed), 0);
    assert!(not_accepted(&refused));
}

/// A send is held for the backlog while it is between one and two times the
/// limit. The backlog then passes twice the limit while the send waits. On
/// release it is checked again and answered as not accepted, rather than
/// committed past the refusal bound its producer was promised.
#[compio::test]
async fn given_a_held_direct_send_when_the_backlog_passes_the_refusal_limit_should_refuse_it_on_release()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(0);
    switch(&owner, false);

    let held = pumped(&owner, async {
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_end(owner) == 1).await;
        assert_eq!(status(&first), 0);
        owner.request_rewrite_segments(namespace(), staged_revision(&owner));
        let backlog = |owner: &IoTestShard| {
            owner
                .plane
                .partitions()
                .get_by_ns(&namespace())
                .unwrap()
                .long_term_backlog()
        };
        until(&owner, |owner| backlog(owner).is_some()).await;
        let backlog = backlog(&owner).unwrap();
        assert!(backlog > 2);

        // The send arrives while the backlog sits near twice the limit, so it
        // waits here with a deadline rather than committing or being refused.
        owner.set_long_term_backlog_limit(backlog.div_ceil(2));
        let held = submit_send(&owner, 2, 100);
        until(&owner, IoTestShard::holds_routed_sends).await;
        assert_eq!(committed_end(&owner), 1);

        // The backlog passes twice the limit before the deadline is up.
        owner.set_long_term_backlog_limit(1);
        until(&owner, |_| !held.is_empty()).await;
        assert_eq!(committed_end(&owner), 1, "the held send did not commit");
        held
    })
    .await;

    assert!(not_accepted(&held));
}

/// A send to a partition that does not place its batches waits here for the
/// backlog, with no send waiting for its object, while the partition is
/// deleted and created anew within one tick. The drop answers it as not
/// accepted, so it does not reach the partition created in its place, whose
/// first send commits.
#[compio::test]
async fn given_a_send_held_for_the_backlog_when_its_partition_is_replaced_within_a_tick_should_answer_it_at_once()
 {
    assert_replacement_answers_a_send_held_for_the_backlog(false).await;
}

/// The same for a partition that places its batches, whose send waits for
/// the backlog among the delayed fresh sends.
#[compio::test]
async fn given_a_placed_send_delayed_for_the_backlog_when_its_partition_is_replaced_within_a_tick_should_answer_it_at_once()
 {
    assert_replacement_answers_a_send_held_for_the_backlog(true).await;
}

/// Hold a send of the partition [`namespace`] for its long-term backlog,
/// with no send waiting for its object, then replace the partition.
async fn assert_replacement_answers_a_send_held_for_the_backlog(places_batches: bool) {
    let directory = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(0);
    if !places_batches {
        give_publisher(&owner);
        switch(&owner, false);
    }

    let replacing = pumped(&owner, async {
        if !places_batches {
            until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        }
        let first = submit_send(&owner, 1, 100);
        until(&owner, |owner| {
            committed_end(owner) == 1 && !first.is_empty()
        })
        .await;
        assert_eq!(status(&first), 0);
        owner.request_rewrite_segments(namespace(), staged_revision(&owner));
        let backlog = |owner: &IoTestShard| {
            owner
                .plane
                .partitions()
                .get_by_ns(&namespace())
                .unwrap()
                .long_term_backlog()
        };
        until(&owner, |owner| backlog(owner).is_some()).await;
        let backlog = backlog(&owner).unwrap();

        // Near twice the limit, the send waits close to the longest delay.
        owner.set_long_term_backlog_limit(backlog.div_ceil(2));
        let held = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.metrics().long_term_backlog_value().1 == 1
        })
        .await;
        let created_revision = Box::pin(replace_partition(&owner, replacement.path())).await;
        assert!(!held.is_empty(), "the drop answers the held send");
        assert!(not_accepted(&held));

        let replacing = submit_send_of(&owner, created_revision, 3, 100).await;
        until(&owner, |_| !replacing.is_empty()).await;
        replacing
    })
    .await;

    assert_eq!(
        status(&replacing),
        0,
        "the first send of the new partition commits"
    );
}

/// [`placing_owner`] with an uploader and a rewrite that never ends, so a
/// whole batch its partition commits stays unpublished.
async fn unpublished_owner(directory: &Path) -> IoTestShard {
    let owner = Box::pin(placing_owner(directory)).await;
    give_publisher(&owner);
    owner.set_fresh_uploader(Some(TestUploader::new()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner
}

/// Commit a whole batch to the partition [`namespace`] and have it place
/// again, so its placed sends wait for that batch to be published.
async fn place_behind_an_unpublished_whole_batch(owner: &IoTestShard) {
    switch(owner, false);
    until(owner, |owner| takes_whole_sends(owner, namespace())).await;
    let direct = submit_send(owner, 1, 100);
    until(owner, |owner| committed_end(owner) == 1).await;
    assert_eq!(status(&direct), 0);
    switch(owner, true);
    until(owner, |owner| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .waits_for_whole_tail_publish()
    })
    .await;
}

/// A send held behind unpublished whole batches holds its messages here
/// for as long as the store takes, so it counts against the shard's cap of
/// pending bytes. A placed send to another partition past the cap is
/// answered as not accepted.
#[compio::test]
async fn given_a_send_held_behind_unpublished_whole_batches_when_the_shard_is_at_its_cap_should_refuse_further_sends()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(unpublished_owner(directory.path())).await;
    let other = place_other_partition(&owner);

    let refused = pumped(&owner, async {
        place_behind_an_unpublished_whole_batch(&owner).await;
        let _held = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;
        let held = u64::from(owner.delayed_fresh_send_sizes(namespace())[0]);
        assert_eq!(owner.fresh_pending_bytes_total(), held);
        owner.set_fresh_pending_bytes(held, u64::MAX);

        let refused = submit_send_to(&owner, other, 3, 100);
        until(&owner, |_| !refused.is_empty()).await;
        assert_eq!(committed(&owner, other), 0);
        assert_eq!(owner.delayed_fresh_send_sizes(namespace()).len(), 1);
        refused
    })
    .await;

    assert!(not_accepted(&refused));
    assert_eq!(owner.metrics().fresh_cap_denials_value(), (0, 1));
}

#[test]
fn given_no_users_when_authorizing_a_send_without_an_attachment_should_refuse() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.plane.inner_mut().0 =
        IggyMetadata::new(None, None, None, None, IoTestMetadata::default(), None);
    assert_eq!(
        owner.authorize_partition_write(&send_request(namespace(), 1), None),
        Err(IggyError::Unauthorized)
    );
}

#[compio::test]
async fn given_a_held_send_when_freshness_expires_should_count_each_refusal_once() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let answers = [1, 2].map(|client| {
        let (reply, answer) = channel(1);
        owner.hold_send(send_request(namespace(), client), reply, None);
        answer
    });
    owner
        .plane
        .metadata()
        .applied_frontier()
        .begin_storage_verification();
    owner.release_held_sends().await;
    assert!(answers.iter().all(not_accepted));
    assert_eq!(owner.metrics().fresh_load_value().1, 2);
}

/// A client sends again while its first send waits for its upload, and the
/// second send waits on the shard ahead of a send of another client. The
/// partition takes one request of a client at a time, so the release refuses
/// the second send as not accepted, and the send behind it with it, which
/// would otherwise commit ahead of the one its producer sends again. Each
/// refusal counts once.
#[compio::test]
async fn given_a_held_send_of_a_client_with_an_unanswered_send_when_released_should_refuse_it_and_the_sends_behind_it()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    let (reply, _first) = channel(1);
    assert!(!owner.offer_fresh_send(send_request(namespace(), 1), reply, None));
    let second_of_its_client =
        send_request(namespace(), 1).transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.request += 1;
        });
    let answers = [second_of_its_client, send_request(namespace(), 2)].map(|request| {
        let (reply, answer) = channel(1);
        owner.hold_send(request, reply, None);
        answer
    });

    owner.release_held_sends().await;

    assert!(answers.iter().all(not_accepted));
    assert!(!owner.holds_routed_sends());
    assert_eq!(owner.metrics().fresh_load_value().1, 2);
}

#[compio::test]
async fn given_two_staged_sends_when_the_first_session_ends_should_refuse_both() {
    assert_staged_refusals(IggyError::StaleClient).await;
}

#[compio::test]
async fn given_two_staged_sends_when_freshness_expires_should_refuse_both() {
    assert_staged_refusals(IggyError::TransientNotAccepted).await;
}

async fn assert_staged_refusals(first_error: IggyError) {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 2);
    let metadata = owner.plane.metadata();
    let registration = PrepareHeader {
        operation: Operation::Register,
        client: 1,
        op: 1,
        ..Default::default()
    };
    let attachment = {
        let mut table = metadata.client_table.borrow_mut();
        table
            .commit_register(
                1,
                0,
                [0x5a; 32],
                build_reply_message_with(&registration, 0, |_| {}),
            )
            .unwrap();
        ConsumerAttachment {
            session: table.attach_session(1, 1, 0).unwrap(),
            metadata: metadata
                .mux_stm
                .streams()
                .consumer_offset_metadata(namespace(), None, 1)
                .unwrap(),
        }
    };
    pumped(&owner, async {
        let (reply, first) = channel(1);
        assert!(!owner.offer_routed_fresh_send(
            send_request(namespace(), 1),
            reply,
            Some(attachment)
        ));
        until(&owner, |_| uploader.started() == 1).await;
        let first_bytes = owner.fresh_pending_bytes_total();
        let second = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let second_bytes = owner.fresh_pending_bytes_total() - first_bytes;
        if first_error == IggyError::StaleClient {
            assert!(metadata.client_table.borrow_mut().end_session(1, 0, 1, 2));
        } else {
            metadata.applied_frontier().begin_storage_verification();
        }
        uploader.settle(0, true);
        until(&owner, |_| !first.is_empty()).await;
        assert_eq!(status(&first), first_error.as_code());
        assert!(
            !second.is_empty(),
            "the second claim must be refused before its upload finishes"
        );
        assert!(not_accepted(&second));
        assert_eq!(
            owner.fresh_pending_bytes_total(),
            second_bytes,
            "the object of the second send still uploads"
        );
        assert!(owner.fresh_writes.unanswered_sends().borrow().is_empty());
        uploader.settle(1, true);
        until(&owner, |owner| owner.metrics().fresh_load_value().2 == 0).await;
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(committed_end(&owner), 0);
        assert_eq!(owner.metrics().fresh_load_value().1, 2);
    })
    .await;
}

/// Two sends wait behind unpublished whole batches, and the shard stops
/// taking partition requests. The first is refused when its delay ends, well
/// before the hold itself does, and the second is refused with it.
#[compio::test]
async fn given_delayed_sends_when_partition_requests_stop_should_refuse_them_before_their_upload() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_whole_tail_hold_max(Duration::from_secs(3600));

    let (first, second) = pumped(&owner, async {
        place_behind_an_unpublished_whole_batch(&owner).await;
        let first = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;
        let second = submit_send(&owner, 3, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 2
        })
        .await;

        owner
            .plane
            .metadata()
            .applied_frontier()
            .begin_storage_verification();
        until(&owner, |_| !first.is_empty() && !second.is_empty()).await;
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(uploader.attempts.get(), 0);
        assert_eq!(committed_end(&owner), 1);
        (first, second)
    })
    .await;

    assert!(not_accepted(&first));
    assert!(not_accepted(&second));
}

/// Two sends wait behind unpublished whole batches. The first is asked
/// again every step and stays ahead of the second, so it cannot be
/// overtaken once the batches are published. Each counts once as a delayed
/// send, however often it is asked.
#[compio::test]
async fn given_sends_held_behind_unpublished_whole_batches_when_the_first_is_asked_again_should_keep_it_ahead()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(unpublished_owner(directory.path())).await;

    pumped(&owner, async {
        place_behind_an_unpublished_whole_batch(&owner).await;
        let _first = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;
        compio::time::sleep(Duration::from_millis(25)).await;
        let _second = submit_send(&owner, 3, 300);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 2
        })
        .await;
        let order = owner.delayed_fresh_send_sizes(namespace());
        assert!(order[0] < order[1], "{order:?}");
        assert_eq!(owner.metrics().long_term_backlog_value().1, 2);

        let watch_until = std::time::Instant::now() + Duration::from_millis(400);
        while std::time::Instant::now() < watch_until {
            assert_eq!(owner.delayed_fresh_send_sizes(namespace()), order);
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        assert_eq!(owner.metrics().long_term_backlog_value().1, 2);
        assert_eq!(committed_end(&owner), 1);
    })
    .await;
}

/// Two sends wait behind unpublished whole batches, and the first waits out
/// its bound. The second is refused in the same step, so it cannot commit
/// ahead of the first once its producer sends that again.
#[compio::test]
async fn given_sends_held_behind_unpublished_whole_batches_when_the_first_times_out_should_refuse_the_second_with_it()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(unpublished_owner(directory.path())).await;
    owner.set_whole_tail_hold_max(Duration::from_millis(400));

    let (first, second) = pumped(&owner, async {
        place_behind_an_unpublished_whole_batch(&owner).await;
        let first = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;
        compio::time::sleep(Duration::from_millis(200)).await;
        let second = submit_send(&owner, 3, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 2
        })
        .await;

        until(&owner, |_| !first.is_empty()).await;
        assert!(!second.is_empty(), "refused in the same step");
        assert_eq!(
            owner.delayed_fresh_send_sizes(namespace()),
            Vec::<u32>::new()
        );
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(committed_end(&owner), 1);
        (first, second)
    })
    .await;

    assert!(not_accepted(&first));
    assert!(not_accepted(&second));
}

/// A send waits behind unpublished whole batches, and the topic switches
/// back to `geo_tiered`. The rewrite no longer hurries to publish them, so
/// the send is refused at once instead of after its bound, and a later
/// send goes to the partition with its messages.
#[compio::test]
async fn given_a_send_held_behind_unpublished_whole_batches_when_the_partition_stops_placing_should_refuse_it_at_once()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(unpublished_owner(directory.path())).await;

    let (held, later, waited) = pumped(&owner, async {
        place_behind_an_unpublished_whole_batch(&owner).await;
        let held = submit_send(&owner, 2, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;

        let switched = std::time::Instant::now();
        switch(&owner, false);
        until(&owner, |_| !held.is_empty()).await;
        let waited = switched.elapsed();
        assert_eq!(
            owner.delayed_fresh_send_sizes(namespace()),
            Vec::<u32>::new()
        );
        assert_eq!(owner.fresh_pending_bytes_total(), 0);

        let later = submit_send(&owner, 3, 100);
        until(&owner, |owner| committed_end(owner) == 2).await;
        (held, later, waited)
    })
    .await;

    assert!(not_accepted(&held));
    assert_eq!(status(&later), 0);
    assert!(!placed_at(&owner, 1));
    assert!(waited < Duration::from_secs(1), "{waited:?}");
}

/// A send waits for its upload, and a later send of its partition is held
/// for the partition's backlog. The store fails the upload on every
/// attempt, and the held send is answered as not accepted with it, so it
/// cannot commit ahead of the send its producer sends again.
#[compio::test]
async fn given_a_send_held_for_the_backlog_behind_an_upload_when_the_upload_fails_should_answer_it_as_not_accepted()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(0);

    let answers = pumped(&owner, async {
        let first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_end(owner) == 1).await;
        assert_eq!(status(&first), 0);
        owner.request_rewrite_segments(namespace(), staged_revision(&owner));
        until(&owner, |owner| {
            owner
                .plane
                .partitions()
                .get_by_ns(&namespace())
                .unwrap()
                .long_term_backlog()
                .is_some_and(|backlog| backlog > 2)
        })
        .await;

        let failed = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        for attempt in 1..3 {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == attempt + 2).await;
        }
        owner.set_long_term_backlog_limit(1);
        let held = submit_send(&owner, 3, 100);
        until(&owner, |owner| {
            owner.delayed_fresh_send_sizes(namespace()).len() == 1
        })
        .await;

        uploader.settle(3, false);
        until(&owner, |_| !failed.is_empty() && !held.is_empty()).await;
        assert_eq!(
            owner.delayed_fresh_send_sizes(namespace()),
            Vec::<u32>::new()
        );
        assert_eq!(owner.fresh_pending_bytes_total(), 0);
        assert_eq!(committed_end(&owner), 1);
        [failed, held]
    })
    .await;

    for answer in &answers {
        assert!(not_accepted(answer));
    }
}

/// The partition stops placing while a send waits for its upload, and a
/// later send is held for the backlog. Once its delay is over it still
/// waits for the upload, and no longer asks the pump to wake for it, which
/// would wake the pump at once on every turn until the upload ends.
#[compio::test]
async fn given_a_send_held_for_the_backlog_behind_an_upload_when_its_delay_is_over_should_drop_its_deadline()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    give_publisher(&owner);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 1);
    owner.set_long_term_writer(Some(Rc::new(HeldWriter)));
    owner.set_long_term_backlog_limit(0);

    let answers = pumped(&owner, async {
        let first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_end(owner) == 1).await;
        owner.request_rewrite_segments(namespace(), staged_revision(&owner));
        let backlog = |owner: &IoTestShard| {
            owner
                .plane
                .partitions()
                .get_by_ns(&namespace())
                .unwrap()
                .long_term_backlog()
        };
        until(&owner, |owner| {
            backlog(owner).is_some_and(|backlog| backlog > 2)
        })
        .await;

        let placed = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        owner.set_long_term_backlog_limit(backlog(&owner).unwrap() - 1);
        let held = submit_send(&owner, 3, 100);
        until(&owner, |owner| {
            owner.metrics().long_term_backlog_value().1 == 1
        })
        .await;
        assert!(owner.fresh_writes.routes.next_due().is_some());

        until(&owner, |owner| {
            owner.fresh_writes.routes.next_due().is_none()
        })
        .await;
        assert!(owner.holds_routed_sends(), "still behind the upload");
        assert_eq!(committed_end(&owner), 1);

        // Lift the backlog gate so the released send is not refused for a
        // backlog that only the stalled rewrite would relieve.
        owner.set_long_term_backlog_limit(0);
        uploader.settle(1, true);
        until(&owner, |owner| committed_end(owner) == 3).await;
        assert!(!owner.holds_routed_sends());
        [first, placed, held]
    })
    .await;

    for answer in &answers {
        assert_eq!(status(answer), 0);
    }
}
