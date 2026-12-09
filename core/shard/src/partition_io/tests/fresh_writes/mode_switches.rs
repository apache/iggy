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
/// so its primary takes whole sends.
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

fn status(answer: &Receiver<Option<Message<GenericHeader>>>) -> u32 {
    answer
        .try_recv()
        .unwrap()
        .unwrap()
        .try_into_typed::<iggy_binary_protocol::ReplyHeader>()
        .unwrap()
        .header()
        .status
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
/// again. Its first placed send waits for a stored manifest to list the
/// whole batch, and the object of the next one claims where it commits,
/// 2, not the 1 the shard expected before the direct send took it.
#[compio::test]
async fn given_a_direct_send_between_placed_ones_when_the_partition_places_again_should_claim_where_the_next_commits()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    give_publisher(&owner);
    let store = executor.0.store();

    let (refused, last) = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_end(owner) == 1).await;
        switch(&owner, false);
        until(&owner, |owner| takes_whole_sends(owner, namespace())).await;
        let _direct = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_end(owner) == 2).await;
        switch(&owner, true);
        let refused = submit_send(&owner, 3, 100);
        until(&owner, |_| !refused.is_empty()).await;
        rewrite_up_to(&owner, 1).await;
        // The fence lifts once a stored manifest lists the whole batch.
        until(&owner, |owner| {
            let partitions = owner.plane.partitions();
            partitions
                .get_by_ns(&namespace())
                .unwrap()
                .takes_placed_sends()
        })
        .await;
        let last = submit_send(&owner, 4, 100);
        until(&owner, |owner| committed_end(owner) == 3).await;
        (refused, last)
    })
    .await;

    assert_eq!(
        status(&refused),
        iggy_common::IggyError::TransientNotAccepted.as_code()
    );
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
    assert_eq!(claims, [0, 2]);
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
