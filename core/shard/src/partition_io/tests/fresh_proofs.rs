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

//! Fresh objects that describe themselves: the index of each object, and
//! the proof rows that bind the batches that committed to where they did.

use super::fresh_writes::{
    GatedUploader, LONG_INTERVAL, TestUploader, acknowledge, committed, committed_sends,
    fresh_objects, layout, past_grace, place_partitions, place_stuck_partition, placing_owner,
    rewrite_up_to, status, store_manifest, stored_placed_batches, submit_request, submit_send,
    submit_send_to, sweep, swept_owner,
};
use super::segment_uploads::{namespace, pumped, until};
use super::*;
use iggy_binary_protocol::WireDecode;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader, BatchProducer};
use iggy_binary_protocol::placement::{self, PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::responses::messages::SendMessagesResponse;
use iggy_object_store::{FreshIndex, FreshObjectId, FreshProofRow, MemoryStore, ObjectStore};
use partitions::{ProvenBatch, object_prefix, plan_partition, scan_fresh_objects};

const CLUSTER_UID: u128 = 0x00c1_05e5_0000_0000_0000_0000_0000_0042;

/// A fresh object the store holds, as a reader of the store alone finds it.
struct StoredObject {
    id: FreshObjectId,
    index: FreshIndex,
    bytes: bytes::Bytes,
}

/// Every fresh object in `store`, in the order of their ids, each read
/// whole and its index decoded under its key.
async fn stored_objects(store: &MemoryStore) -> Vec<StoredObject> {
    let mut keys = store.keys();
    keys.sort();
    let mut objects = Vec::new();
    for key in keys {
        let Some(id) = layout().parse_fresh_key(&key) else {
            continue;
        };
        let id = FreshObjectId::from_raw(id);
        let size = store.head(&key).await.unwrap().size;
        let bytes = store.get_range(&key, 0..size).await.unwrap().bytes;
        let index = FreshIndex::decode(&bytes, id)
            .unwrap_or_else(|error| panic!("object {key} does not decode: {error}"));
        objects.push(StoredObject { id, index, bytes });
    }
    objects
}

/// The distinct proof rows of `partition` across `objects`, by the offset
/// of their batch, each with the objects that carry it.
fn proof_rows(
    objects: &[StoredObject],
    partition: IggyNamespace,
) -> BTreeMap<u64, Vec<(FreshProofRow, FreshObjectId)>> {
    let mut rows: BTreeMap<u64, Vec<(FreshProofRow, FreshObjectId)>> = BTreeMap::new();
    for object in objects {
        let Some(row) = object.index.partition(partition.inner()) else {
            continue;
        };
        for proof in object.index.proofs_of(row) {
            rows.entry(proof.base_offset)
                .or_default()
                .push((*proof, object.id));
        }
    }
    rows
}

/// The placed batch that `proof` rebuilds from the rows of the objects
/// that hold it, as a reader of the store alone gets it.
fn rebuilt(
    objects: &[StoredObject],
    partition: IggyNamespace,
    proof: &FreshProofRow,
) -> [u8; PLACED_BATCH_SIZE] {
    let source = objects
        .iter()
        .find(|object| object.id == proof.object_id)
        .expect("the object that holds the blob is stored");
    let row = source
        .index
        .partition(partition.inner())
        .expect("the source object holds the partition");
    let rebuilt = PlacedBatch::try_from(ProvenBatch::find(proof, row, &source.index).unwrap())
        .expect("the rows rebuild the committed placed batch");
    let start = usize::try_from(rebuilt.placement.position).unwrap();
    let end = start + usize::try_from(rebuilt.placement.length).unwrap();
    assert!(
        rebuilt.placement.matches(&source.bytes[start..end]),
        "the placement names the blob of the batch"
    );
    let mut bytes = [0; PLACED_BATCH_SIZE];
    rebuilt.encode_into(&mut bytes);
    bytes
}

/// Wait until the store holds a proof row of each of the first `batches`
/// batches of every one of `partitions`.
async fn until_proven(
    owner: &IoTestShard,
    store: &MemoryStore,
    partitions: &[IggyNamespace],
    batches: u64,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let objects = Box::pin(stored_objects(store)).await;
        if partitions
            .iter()
            .all(|partition| proof_rows(&objects, *partition).len() as u64 >= batches)
        {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the batches were not all proven, with {} objects stored and {} uploads",
            objects.len(),
            owner.metrics().fresh_uploads_value().0
        );
        compio::time::sleep(TASK_POLL_INTERVAL).await;
    }
}

/// A shard that leads `PARTITIONS` placing partitions takes one send per
/// partition in each round, and the next round starts once the last one
/// committed. Every object decodes as a reader finds it. The row of each
/// committed batch rides an object of its own round or of the next one, and
/// those of the last round an object of rows alone. There is one distinct
/// row per batch, and a reader rebuilds from them exactly the placed batches
/// the partition committed.
#[compio::test]
async fn given_sends_in_rounds_when_each_round_commits_should_prove_its_batches_in_the_objects_of_the_next()
 {
    const PARTITIONS: usize = 4;
    const ROUNDS: u64 = 4;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let placing = place_partitions(&owner, PARTITIONS);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);
    owner.set_fresh_cluster_uid(CLUSTER_UID);
    owner.set_fresh_upload_pace(Duration::from_millis(20), 2);

    let objects_after_round = pumped(&owner, async {
        let mut request = 0;
        let mut objects_after_round = Vec::new();
        for round in 1..=ROUNDS {
            for partition in &placing {
                request += 1;
                owner.offer_fresh_send(
                    sized_send_request(*partition, request, 100),
                    channel(1).0,
                    None,
                );
            }
            until(&owner, |owner| {
                placing
                    .iter()
                    .all(|partition| committed(owner, *partition) == round)
            })
            .await;
            objects_after_round.push(uploader.store().keys().len());
        }
        until_proven(&owner, uploader.store(), &placing, ROUNDS).await;
        objects_after_round
    })
    .await;

    let objects = Box::pin(stored_objects(uploader.store())).await;
    for object in &objects {
        assert_eq!(object.index.header().object_id, object.id);
        assert_eq!(object.index.header().cluster_uid, CLUSTER_UID);
        assert_eq!(object.index.object_len(), object.bytes.len() as u64);
    }
    let round_of = |object: FreshObjectId| {
        let position = objects
            .iter()
            .position(|stored| stored.id == object)
            .unwrap();
        1 + objects_after_round
            .iter()
            .position(|after| position < *after)
            .unwrap_or(objects_after_round.len()) as u64
    };
    for partition in &placing {
        let rows = proof_rows(&objects, *partition);
        let offsets: Vec<u64> = rows.keys().copied().collect();
        assert_eq!(
            offsets,
            (0..ROUNDS).collect::<Vec<_>>(),
            "every batch of {partition:?} is proven"
        );
        for (offset, carried) in &rows {
            assert!(
                carried.iter().all(|(row, _)| *row == carried[0].0),
                "one row for the batch at {offset}: {carried:?}"
            );
            let (row, carrier) = carried[0];
            assert_ne!(carrier, row.object_id);
            assert!(
                round_of(carrier) <= round_of(row.object_id) + 1,
                "the batch at {offset} is proven in its own round or the next"
            );
        }
    }
    let committed_batches = stored_placed_batches(directory.path());
    for (offset, carried) in proof_rows(&objects, namespace()) {
        let mut committed = [0; PLACED_BATCH_SIZE];
        committed_batches[usize::try_from(offset).unwrap()].encode_into(&mut committed);
        assert_eq!(
            rebuilt(&objects, namespace(), &carried[0].0),
            committed,
            "the rows rebuild the batch at {offset} byte for byte"
        );
        assert_eq!(
            carried[0].0.placed_checksum,
            placement::checksum_of(&committed)
        );
    }
    assert!(
        objects.last().unwrap().index.is_confirmation(),
        "the rows of the last round go out alone"
    );
    let claims: Vec<u64> = objects
        .iter()
        .filter_map(|object| object.index.partition(namespace().inner()))
        .filter(|row| row.batch_count > 0)
        .map(|row| row.claimed_first_offset)
        .collect();
    assert_eq!(
        claims,
        (0..ROUNDS).collect::<Vec<_>>(),
        "with nothing refused, each claim is where its batch committed"
    );
}

/// The store refuses for good the object that carries the row of the first
/// batch. The next object carries it again, and claims where its own batch
/// commits after the refused send.
#[compio::test]
async fn given_an_object_that_carried_proof_rows_when_the_store_refuses_it_for_good_should_carry_them_in_the_next_object()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        uploader.refuses.set(true);
        let refused = submit_send(&owner, 2, 100);
        until(&owner, |_| !refused.is_empty()).await;
        uploader.refuses.set(false);
        let _third = submit_send(&owner, 3, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
    })
    .await;

    let objects = Box::pin(stored_objects(uploader.store())).await;
    assert_eq!(objects.len(), 2, "the refused object is not in the store");
    let rows = proof_rows(&objects, namespace());
    assert_eq!(rows.keys().copied().collect::<Vec<_>>(), [0]);
    let (row, carrier) = rows[&0][0];
    assert_eq!(row.object_id, objects[0].id);
    assert_eq!(carrier, objects[1].id);
    let committed_batches = stored_placed_batches(directory.path());
    let mut committed = [0; PLACED_BATCH_SIZE];
    committed_batches[0].encode_into(&mut committed);
    assert_eq!(rebuilt(&objects, namespace(), &row), committed);
    let second = objects[1].index.partition(namespace().inner()).unwrap();
    assert_eq!(
        second.claimed_first_offset, 1,
        "the refused send no longer counts in the claim"
    );
    assert_eq!(
        second.proven_below, 0,
        "the row of the batch at 0 was in no stored object"
    );
}

/// The offset that each object which holds batches of `partition` claims
/// for the first of them, in the order of the objects.
fn claims(objects: &[StoredObject], partition: IggyNamespace) -> Vec<u64> {
    objects
        .iter()
        .filter_map(|object| object.index.partition(partition.inner()))
        .filter(|row| row.batch_count > 0)
        .map(|row| row.claimed_first_offset)
        .collect()
}

/// The producer sends a committed send again, and the copy gets the answer
/// of the first send from the receipt of the partition. No object takes the
/// copy, and the next object claims the offset its own batch commits at.
#[compio::test]
async fn given_a_committed_send_sent_again_when_the_partition_answers_it_from_its_receipt_should_claim_where_the_next_batch_commits()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let copy = submit_send(&owner, 1, 100);
        until(&owner, |_| !copy.is_empty()).await;
        let _next = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
    })
    .await;

    let objects = Box::pin(stored_objects(uploader.store())).await;
    let committed = stored_placed_batches(directory.path());
    assert_eq!(committed.len(), 2, "the copy committed nothing");
    assert_eq!(committed[1].placement.object_id, objects[1].id.get());
    assert_eq!(
        claims(&objects, namespace()),
        [0, 1],
        "the batch after the copy commits at 1"
    );
}

/// The partition drains for a handover when the producer sends a committed
/// send again. The partition answers the copy from its receipt as it does
/// outside a drain, so the shard asks it before refusing the copy, and no
/// object takes the copy.
#[compio::test]
async fn given_a_draining_partition_when_a_committed_send_is_sent_again_should_answer_it_from_its_receipt_without_an_upload()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));

    let copy = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .begin_handover_drain(std::time::Instant::now() + Duration::from_secs(60));
        let copy = submit_send(&owner, 1, 100);
        until(&owner, |_| !copy.is_empty()).await;
        copy
    })
    .await;

    assert_eq!(base_offset(&copy), 0, "the answer of the first send");
    assert_eq!(owner.metrics().fresh_uploads_value().0, 1);
    assert_eq!(stored_placed_batches(directory.path()).len(), 1);
}

/// The partition protects the retries of two clients, and one of them
/// committed a send. Sends of two new clients wait for their uploads, so the
/// partition takes the first of them and refuses the second for want of a
/// slot. The object of the second is answered when it is sealed, and the
/// object after it claims the offset its batch commits at.
#[compio::test]
async fn given_a_full_retry_table_when_sends_of_new_clients_wait_for_their_uploads_should_refuse_the_first_past_its_capacity_and_claim_where_the_later_batches_commit()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .unwrap()
        .set_dedup_clients_max(2);
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 3);

    let (second, refused, last) = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;

        let second = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let refused = submit_send(&owner, 3, 100);
        until(&owner, |_| uploader.started() == 3 || !refused.is_empty()).await;
        let before = uploader.started();
        let second_of_the_first_client = sized_send_request(namespace(), 1, 100).transmute_header(
            |old, header: &mut RoutedRequestHeader| {
                *header = old;
                header.request += 1;
            },
        );
        let last = submit_request(&owner, second_of_the_first_client);
        until(&owner, |_| uploader.started() == before + 1).await;
        for attempt in 1..=before {
            uploader.settle(attempt, true);
        }
        until(&owner, |owner| committed_sends(owner) == 3).await;
        until(&owner, |_| !refused.is_empty()).await;
        (second, refused, last)
    })
    .await;

    assert_eq!(
        status(&refused),
        iggy_common::IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!([base_offset(&second), base_offset(&last)], [1, 2]);
    let objects = Box::pin(stored_objects(uploader.store())).await;
    assert_eq!(claims(&objects, namespace()), [0, 1, 2]);
}

/// A primary that commits nothing takes more sends than its prepares hold,
/// so the last of them wait in its request queue, and another send of the
/// client of one of those comes. The partition refuses it while the first
/// one waits, so it is refused before its upload. Each object claims the
/// offset its batch takes after the batches minted and queued before it.
#[compio::test]
async fn given_sends_queued_in_the_partition_when_it_refuses_another_send_should_claim_the_offsets_the_later_batches_take()
 {
    const PREPARES: u64 = consensus::PIPELINE_PREPARE_QUEUE_MAX as u64;
    const QUEUED: u64 = 2;
    const AFTER: u64 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let stuck = place_stuck_partition(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    let handed = |owner: &IoTestShard, objects: u64| {
        owner.metrics().fresh_uploads_value().0 == objects
            && owner.fresh_pending_bytes(stuck) == (0, 0)
    };

    let (waiting, refused) = pumped(&owner, async {
        let mut waiting = Vec::new();
        for request in 1..=PREPARES + QUEUED {
            waiting.push(submit_send_to(&owner, stuck, request, 100));
            until(&owner, |owner| handed(owner, request)).await;
        }
        let second_of_its_client = sized_send_request(stuck, PREPARES + QUEUED, 100)
            .transmute_header(|old, header: &mut RoutedRequestHeader| {
                *header = old;
                header.request += 1;
            });
        let refused = submit_request(&owner, second_of_its_client);
        until(&owner, |_| !refused.is_empty()).await;
        for request in PREPARES + QUEUED + 1..=PREPARES + QUEUED + AFTER {
            waiting.push(submit_send_to(&owner, stuck, request, 100));
            until(&owner, |owner| handed(owner, request)).await;
        }
        (waiting, refused)
    })
    .await;

    assert!(waiting.iter().all(|answer| answer.is_empty()));
    assert_eq!(
        status(&refused),
        iggy_common::IggyError::TransientNotAccepted.as_code()
    );
    let objects = Box::pin(stored_objects(uploader.store())).await;
    let taken = PREPARES + QUEUED;
    let expected: Vec<u64> = (0..taken + AFTER).collect();
    assert_eq!(claims(&objects, stuck), expected);
}

/// A client sends again while its first send is not answered: once while
/// the first one is prepared in its partition, and once while it waits for
/// its upload. The partition takes one request of a client at a time, so it
/// would refuse the second send when it reaches it. The send of another
/// client comes next, and its object is sealed before that. The second send
/// is refused before its upload, so no object counts it, and the other
/// send's object claims where its batch commits.
#[compio::test]
async fn given_a_client_with_an_unanswered_send_when_it_sends_again_should_refuse_the_second_before_its_upload()
 {
    for first_prepared in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let owner = Box::pin(placing_owner(directory.path())).await;
        let stuck = place_stuck_partition(&owner);
        let uploader = GatedUploader::new();
        owner.set_fresh_uploader(Some(uploader.clone()));
        owner.set_fresh_upload_pace(Duration::ZERO, 3);
        let prepared = |owner: &IoTestShard| {
            let partitions = owner.plane.partitions();
            let partition = partitions.get_by_ns(&stuck).unwrap();
            partition.consensus().sequencer().current_sequence()
        };

        let (second, other) = pumped(&owner, async {
            let _first = submit_send_to(&owner, stuck, 1, 100);
            until(&owner, |_| uploader.started() == 1).await;
            if first_prepared {
                uploader.settle(0, true);
                until(&owner, |owner| prepared(owner) == 1).await;
            }
            let second_of_its_client = sized_send_request(stuck, 1, 100).transmute_header(
                |old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.request += 1;
                },
            );
            let second = submit_request(&owner, second_of_its_client);
            until(&owner, |_| uploader.started() == 2 || !second.is_empty()).await;
            let before = uploader.started();
            let other = submit_send_to(&owner, stuck, 3, 100);
            until(&owner, |_| uploader.started() == before + 1).await;
            for attempt in usize::from(first_prepared)..=before {
                uploader.settle(attempt, true);
            }
            until(&owner, |owner| {
                prepared(owner) == 2 && owner.fresh_pending_bytes(stuck) == (0, 0)
            })
            .await;
            acknowledge(&owner, stuck, 1..=2).await;
            until(&owner, |_| !second.is_empty() && !other.is_empty()).await;
            (second, other)
        })
        .await;

        assert_eq!(
            status(&second),
            iggy_common::IggyError::TransientNotAccepted.as_code(),
            "first prepared: {first_prepared}"
        );
        assert_eq!(base_offset(&other), 1, "first prepared: {first_prepared}");
        let objects = Box::pin(stored_objects(uploader.store())).await;
        assert_eq!(
            claims(&objects, stuck),
            [0, 1],
            "first prepared: {first_prepared}"
        );
    }
}

/// A batch of an idempotent producer prepares, and one that skips the next
/// batch of the producer comes while the prepares are full. The producer
/// check that the partition runs when it promotes the batch refuses it, so
/// its object is answered as that check answers it when it is sealed, and
/// holds nothing of it. The objects sealed after that claim the offsets
/// their batches commit at.
#[compio::test]
async fn given_a_batch_that_skips_its_producers_next_one_when_its_object_is_sealed_should_answer_it_there_and_claim_where_the_later_batches_commit()
 {
    // A partition that keeps the long-term log keeps its last prepare slot
    // for its geo position commands, so its sends fill one fewer.
    const PREPARES: u64 = consensus::PIPELINE_PREPARE_QUEUE_MAX as u64 - 1;
    const AFTER: u64 = 2;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let stuck = place_stuck_partition(&owner);
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    let producer = |base_sequence| BatchProducer::new(7, 0, base_sequence).unwrap();
    let partition = |owner: &IoTestShard| {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_by_ns(&stuck).unwrap();
        (
            partition.consensus().sequencer().current_sequence(),
            partition.consensus().request_queue_len(),
            partition.consensus().commit_min(),
        )
    };
    let handed = |owner: &IoTestShard, prepared: u64| {
        owner.fresh_pending_bytes(stuck) == (0, 0) && {
            let (sequence, queued, _) = partition(owner);
            sequence == prepared && queued == 0
        }
    };

    let (prepared, skipping, later) = pumped(&owner, async {
        let mut prepared = Vec::new();
        prepared.push(submit_producer_send_to(&owner, stuck, 1, producer(0)));
        until(&owner, |owner| handed(owner, 1)).await;
        for request in 2..=PREPARES {
            prepared.push(submit_send_to(&owner, stuck, request, 100));
            until(&owner, |owner| handed(owner, request)).await;
        }
        let skipping = submit_producer_send_to(&owner, stuck, PREPARES + 1, producer(2));
        until(&owner, |_| !skipping.is_empty()).await;
        assert_eq!(
            partition(&owner),
            (PREPARES, 0, 0),
            "it never reaches the partition"
        );

        acknowledge(&owner, stuck, 1..=PREPARES).await;
        until(&owner, |owner| partition(owner).2 == PREPARES).await;

        let mut later = Vec::new();
        for request in PREPARES + 2..=PREPARES + 1 + AFTER {
            later.push(submit_send_to(&owner, stuck, request, 100));
            until(&owner, |owner| handed(owner, request - 1)).await;
        }
        acknowledge(&owner, stuck, PREPARES + 1..=PREPARES + AFTER).await;
        until(&owner, |_| later.iter().all(|answer| !answer.is_empty())).await;
        (prepared, skipping, later)
    })
    .await;

    assert_eq!(
        status(&skipping),
        iggy_common::IggyError::ProducerSequenceOutOfOrder.as_code()
    );
    let prepared_at: Vec<u64> = prepared.iter().map(base_offset).collect();
    assert_eq!(prepared_at, (0..PREPARES).collect::<Vec<_>>());
    let committed_at: Vec<u64> = later.iter().map(base_offset).collect();
    assert_eq!(committed_at, [PREPARES, PREPARES + 1]);
    let objects = Box::pin(stored_objects(uploader.store())).await;
    let expected: Vec<u64> = prepared_at.into_iter().chain(committed_at).collect();
    assert_eq!(
        claims(&objects, stuck),
        expected,
        "no object holds the refused batch, and every other batch claims where it commits"
    );
}

/// A batch that skips the next one of its producer and a send of no
/// producer share an object, and the next object is sealed before either
/// reaches the partition. The partition never takes the skipping batch, so
/// the object leaves it out and claims for the send behind it the offset it
/// commits at. A recovery from the store alone takes back every
/// acknowledged send, none of them proven.
#[compio::test]
async fn given_an_object_with_a_batch_its_producer_check_refuses_when_a_later_object_is_sealed_should_recover_every_acknowledged_send()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_cluster_uid(CLUSTER_UID);
    owner.set_fresh_upload_pace(LONG_INTERVAL, 3);
    let producer = |base_sequence| BatchProducer::new(7, 0, base_sequence).unwrap();

    let (skipping, behind, later) = pumped(&owner, async {
        let _first = submit_producer_send_to(&owner, namespace(), 1, producer(0));
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;

        let skipping = submit_producer_send_to(&owner, namespace(), 2, producer(2));
        let behind = submit_send(&owner, 3, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let later = submit_send(&owner, 4, 100);
        until(&owner, |_| uploader.started() == 3).await;
        uploader.settle(1, true);
        uploader.settle(2, true);
        until(&owner, |owner| committed_sends(owner) == 3).await;
        until(&owner, |_| !skipping.is_empty()).await;
        (skipping, behind, later)
    })
    .await;

    assert_eq!(
        status(&skipping),
        iggy_common::IggyError::ProducerSequenceOutOfOrder.as_code()
    );
    assert_eq!([base_offset(&behind), base_offset(&later)], [1, 2]);
    let recovery = Box::pin(recovered(&owner, uploader.store())).await;
    assert_eq!(recovery.plan.proven_end, 1);
    assert_eq!(recovery.dropped, []);
    assert_eq!(
        blobs(&recovery.plan.batches),
        blobs(&stored_placed_batches(directory.path())),
        "every acknowledged send comes back where it committed"
    );
}

/// What a recovery from `store` alone, with no stored manifest, takes back
/// of the partition [`namespace`] of `owner`.
async fn recovered(owner: &IoTestShard, store: &MemoryStore) -> partitions::PartitionRecovery {
    let revision = {
        let partitions = owner.plane.partitions();
        partitions
            .get_by_ns(&namespace())
            .unwrap()
            .created_revision()
    };
    let scan = scan_fresh_objects(store, &layout(), CLUSTER_UID)
        .await
        .unwrap();
    plan_partition(
        CLUSTER_UID,
        object_prefix(namespace(), revision),
        None.into(),
        &scan,
        true,
    )
    .unwrap()
}

/// Where the blob of each of `batches` sits.
fn blobs(batches: &[PlacedBatch]) -> Vec<(u128, u64)> {
    batches
        .iter()
        .map(|batch| (batch.placement.object_id, batch.placement.position))
        .collect()
}

/// The producer sends a committed send again, and two more sends come before
/// the copy is answered. The batch of the first of them is proven, and the
/// ones after it are committed and answered when every disk is lost. A
/// recovery from the store alone takes back each of them.
#[compio::test]
async fn given_a_committed_send_sent_again_when_later_uploads_overlap_it_should_recover_every_acknowledged_send()
 {
    const SENDS: usize = 4;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_cluster_uid(CLUSTER_UID);
    owner.set_fresh_upload_pace(Duration::ZERO, SENDS + 1);

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;

        let copy = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 2 || !copy.is_empty()).await;
        let before = uploader.started();
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == before + 1).await;
        let _third = submit_send(&owner, 3, 100);
        until(&owner, |_| uploader.started() == before + 2).await;
        for attempt in 1..=before {
            uploader.settle(attempt, true);
        }
        until(&owner, |owner| committed_sends(owner) == 2).await;
        assert_eq!(base_offset(&copy), 0, "the answer of the first send");

        // Its object carries the proof of the second send.
        let _fourth = submit_send(&owner, 4, 100);
        until(&owner, |_| uploader.started() == before + 3).await;
        uploader.settle(before + 1, true);
        uploader.settle(before + 2, true);
        until(&owner, |owner| committed_sends(owner) == SENDS as u64).await;
    })
    .await;

    let recovery = Box::pin(recovered(&owner, uploader.store())).await;
    assert_eq!(recovery.plan.proven_end, 2);
    assert_eq!(recovery.dropped, []);
    assert_eq!(
        blobs(&recovery.plan.batches),
        blobs(&stored_placed_batches(directory.path())),
        "every acknowledged send comes back where it committed"
    );
}

/// The producer sends a send again while the first copy still uploads, once
/// as the same request and once as the same batch of an idempotent producer
/// through another client. No object takes the second copy, so the sends
/// that come before the first one commits claim the offsets they commit at.
#[compio::test]
async fn given_a_send_that_uploads_when_its_producer_sends_it_again_should_claim_where_the_later_batches_commit()
 {
    let producer = BatchProducer::new(7, 0, 0).unwrap();
    for copied_by_another_client in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let owner = Box::pin(placing_owner(directory.path())).await;
        let uploader = GatedUploader::new();
        owner.set_fresh_uploader(Some(uploader.clone()));
        owner.set_fresh_upload_pace(Duration::ZERO, 4);

        let copy = pumped(&owner, async {
            let send = |request| submit_producer_send_to(&owner, namespace(), request, producer);
            let _first = send(1);
            until(&owner, |_| uploader.started() == 1).await;
            let copy = send(if copied_by_another_client { 9 } else { 1 });
            until(&owner, |_| uploader.started() == 2 || !copy.is_empty()).await;
            let before = uploader.started();
            let _second = submit_send(&owner, 2, 100);
            until(&owner, |_| uploader.started() == before + 1).await;
            let _third = submit_send(&owner, 3, 100);
            until(&owner, |_| uploader.started() == before + 2).await;
            for attempt in 0..before + 2 {
                uploader.settle(attempt, true);
            }
            until(&owner, |owner| committed_sends(owner) == 3).await;
            until(&owner, |_| !copy.is_empty()).await;
            copy
        })
        .await;

        let objects = Box::pin(stored_objects(uploader.store())).await;
        assert_eq!(
            claims(&objects, namespace()),
            [0, 1, 2],
            "copied by another client: {copied_by_another_client}"
        );
        assert_eq!(
            status(&copy),
            iggy_common::IggyError::TransientNotCommitted.as_code(),
            "the first copy can still commit"
        );
    }
}

/// A producer moves to a newer epoch through another client while the
/// object of its batch of that epoch uploads, and a batch of the epoch the
/// partition holds follows. That object can still fail, so the later batch
/// is answered as not accepted rather than fenced. Once the object failed,
/// the producer sends the batch again and it commits.
#[compio::test]
async fn given_a_newer_epoch_that_only_an_upload_carries_when_a_batch_of_the_held_epoch_follows_should_answer_it_as_not_accepted()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 3);
    let producer = |epoch, base_sequence| BatchProducer::new(7, epoch, base_sequence).unwrap();

    let (newer, older, again) = pumped(&owner, async {
        let _first = submit_producer_send_to(&owner, namespace(), 1, producer(0, 0));
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;

        let newer = submit_producer_send_to(&owner, namespace(), 2, producer(1, 0));
        until(&owner, |_| uploader.started() == 2).await;
        let older = submit_producer_send_to(&owner, namespace(), 3, producer(0, 1));
        until(&owner, |_| !older.is_empty()).await;
        assert_eq!(uploader.started(), 2, "the older batch is never uploaded");
        for (attempt, started) in [(1, 3), (2, 4)] {
            uploader.settle(attempt, false);
            until(&owner, |_| uploader.started() == started).await;
        }
        uploader.settle(3, false);
        until(&owner, |_| !newer.is_empty()).await;

        let again = submit_producer_send_to(&owner, namespace(), 3, producer(0, 1));
        until(&owner, |_| uploader.started() == 5).await;
        uploader.settle(4, true);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        (newer, older, again)
    })
    .await;

    assert_eq!(
        status(&older),
        iggy_common::IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(
        status(&newer),
        iggy_common::IggyError::TransientNotAccepted.as_code(),
        "its object failed"
    );
    assert_eq!(base_offset(&again), 1);
}

/// [`submit_send_to`] of a batch of the idempotent producer `producer`.
fn submit_producer_send_to(
    owner: &IoTestShard,
    partition: IggyNamespace,
    request: u64,
    producer: BatchProducer,
) -> Receiver<Option<Message<GenericHeader>>> {
    let mut send = sized_send_request(partition, request, 100);
    let body = &mut send.as_mut_slice()[size_of::<RoutedRequestHeader>()..];
    let mut batch = BatchHeader::decode(&body[..BATCH_HEADER_SIZE]).unwrap();
    batch.producer = Some(producer);
    batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    batch.encode_into(&mut body[..BATCH_HEADER_SIZE]);
    submit_request(owner, send)
}

/// The offset that the answer to a send, once it is there, confirms.
fn base_offset(answer: &Receiver<Option<Message<GenericHeader>>>) -> u64 {
    let reply = answer.try_recv().unwrap().unwrap();
    SendMessagesResponse::decode(reply.body())
        .unwrap()
        .0
        .confirmations[0]
        .base_offset
}

/// The rows of the partitions this shard leads ride the same object.
#[compio::test]
async fn given_two_partitions_when_both_commit_should_prove_both_in_one_object() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let other = place_partitions(&owner, 2)[1];
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);

    pumped(&owner, async {
        // Stored at once, so the two sends after it share the next window.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _first = submit_send(&owner, 2, 100);
        let _second = submit_send_to(&owner, other, 3, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 2 && committed(owner, other) == 1
        })
        .await;
        until_proven(&owner, uploader.store(), &[namespace()], 2).await;
        until_proven(&owner, uploader.store(), &[other], 1).await;
    })
    .await;

    let objects = Box::pin(stored_objects(uploader.store())).await;
    let both = objects
        .iter()
        .find(|object| {
            let proven = |partition: IggyNamespace| {
                object
                    .index
                    .partition(partition.inner())
                    .is_some_and(|row| row.proof_count > 0)
            };
            proven(namespace()) && proven(other)
        })
        .expect("one object proves the batches of both");
    let other_row = both.index.partition(other.inner()).unwrap();
    assert_eq!(
        other_row.batch_count, 0,
        "proof rows alone for the other partition"
    );
}

/// An object that carries the row of a batch is still uploading when the
/// next one is sealed. The next one claims no proof of that batch, and the
/// one after the upload ends does.
#[compio::test]
async fn given_an_object_whose_proof_rows_still_upload_when_sealing_the_next_should_claim_them_unproven()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = GatedUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_upload_pace(Duration::ZERO, 3);

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |_| uploader.started() == 1).await;
        uploader.settle(0, true);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        // Carries the row of the batch at 0, and holds its upload.
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |_| uploader.started() == 2).await;
        let _third = submit_send(&owner, 3, 100);
        until(&owner, |_| uploader.started() == 3).await;
        uploader.settle(1, true);
        uploader.settle(2, true);
        until(&owner, |owner| committed_sends(owner) == 3).await;
        let _fourth = submit_send(&owner, 4, 100);
        until(&owner, |_| uploader.started() == 4).await;
        uploader.settle(3, true);
        until(&owner, |owner| committed_sends(owner) == 4).await;
    })
    .await;

    let claims: Vec<u64> = stored_placed_batches(directory.path())
        .iter()
        .map(|placed| placed.placement.proven_below)
        .collect();
    assert_eq!(claims, [0, 0, 0, 1]);
}

/// An idle shard stores the rows of the batch that committed last in an
/// object of rows alone, once they waited for `FRESH_CONFIRM_AFTER`, and
/// writes no other.
#[compio::test]
async fn given_an_idle_shard_when_a_batch_commits_should_store_one_object_of_its_proof_alone_after_the_wait()
 {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);

    let elapsed = pumped(&owner, async {
        let sent = owner.bus.monotonic_micros();
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 1 && owner.fresh_uploads_deadline().is_some()
        })
        .await;
        // The pump can start the wait before this task observes the commit.
        let due = owner.fresh_uploads_deadline().expect("proof deadline");
        let delay = Duration::from_micros(due - sent);
        assert!(
            delay >= crate::FRESH_CONFIRM_AFTER,
            "proof due after {delay:?}"
        );
        until(&owner, |_| uploader.store().keys().len() == 2).await;
        let stored = owner.bus.monotonic_micros();
        assert!(
            stored >= due,
            "proof stored at {stored} before deadline {due}"
        );
        compio::time::sleep(2 * crate::FRESH_CONFIRM_AFTER).await;
        Duration::from_micros(stored - sent)
    })
    .await;

    assert!(
        elapsed < crate::FRESH_CONFIRM_AFTER + Duration::from_millis(500),
        "the rows went out within the wait and one upload: {elapsed:?}"
    );
    let objects = Box::pin(stored_objects(uploader.store())).await;
    assert_eq!(objects.len(), 2, "one object of rows alone, and no more");
    let confirmation = &objects[1];
    assert!(confirmation.index.is_confirmation());
    assert_eq!(confirmation.index.batches(), []);
    assert_eq!(
        confirmation.index.object_len(),
        confirmation.index.index_len(),
        "it holds no data"
    );
    let rows = proof_rows(&objects, namespace());
    assert_eq!(rows.keys().copied().collect::<Vec<_>>(), [0]);
    assert_eq!(rows[&0][0].0.object_id, objects[0].id);
    assert_eq!(owner.metrics().fresh_confirmations_value(), 1);
    assert!(owner.metrics().fresh_proof_lag_value().abs() < f64::EPSILON);
}

/// Under steady load each window carries the rows of what committed before
/// it, so no object of rows alone is stored until the load stops.
#[compio::test]
async fn given_steady_sends_when_windows_keep_closing_should_store_no_object_of_rows_alone_until_they_stop()
 {
    const SENDS: u64 = 30;
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);

    let during_load = pumped(&owner, async {
        for request in 1..=SENDS {
            let _answer = submit_send(&owner, request, 100);
            compio::time::sleep(crate::FRESH_CONFIRM_AFTER / 10).await;
        }
        until(&owner, |owner| committed_sends(owner) == SENDS).await;
        let during_load = owner.metrics().fresh_confirmations_value();
        until_proven(&owner, uploader.store(), &[namespace()], SENDS).await;
        during_load
    })
    .await;

    assert_eq!(during_load, 0, "no object of rows alone under load");
    let objects = Box::pin(stored_objects(uploader.store())).await;
    let confirmations: Vec<usize> = objects
        .iter()
        .enumerate()
        .filter(|(_, object)| object.index.is_confirmation())
        .map(|(position, _)| position)
        .collect();
    assert_eq!(
        confirmations,
        [objects.len() - 1],
        "one object of rows alone, after the last send"
    );
}

/// An object of rows alone that the store fails once is tried again under
/// the same id, as an object with data is.
#[compio::test]
async fn given_an_object_of_rows_alone_when_the_store_fails_it_once_should_store_it_on_the_retry() {
    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let uploader = TestUploader::new();
    owner.set_fresh_uploader(Some(uploader.clone()));
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        // The upload of the data was the first attempt.
        uploader.fails_first.set(2);
        until_proven(&owner, uploader.store(), &[namespace()], 1).await;
    })
    .await;

    let objects = Box::pin(stored_objects(uploader.store())).await;
    assert_eq!(objects.len(), 2);
    assert!(objects[1].index.is_confirmation());
    let (retries, ..) = owner.metrics().fresh_load_value();
    assert_eq!(retries, 1);
    assert_eq!(owner.metrics().fresh_confirmations_value(), 1);
}

/// The object of rows alone proves a batch that no long-term segment holds
/// yet, and no placed batch names it. The sweeps keep it past its grace,
/// and delete it once the long-term floor passes the batch it proves and a
/// stored manifest lists that floor.
#[compio::test]
async fn given_an_object_that_proves_a_batch_above_the_floor_when_sweeps_run_past_the_grace_should_keep_it_until_the_floor_passes()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    owner.set_fresh_confirm_after(crate::FRESH_CONFIRM_AFTER);
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    let (data, confirmation) = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        until(&owner, |_| fresh_objects(store).len() == 2).await;
        let objects = fresh_objects(store);

        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        assert_eq!(
            fresh_objects(store),
            objects,
            "the data is named, and its proof is above the floor"
        );
        assert_eq!(owner.metrics().fresh_objects_proving_value(), 1);

        rewrite_up_to(&owner, 0).await;
        store_manifest(&owner, &executor, namespace()).await;
        let unnamed_since = past_grace(now);
        sweep(&owner, unnamed_since).await;
        assert_eq!(
            fresh_objects(store),
            [objects[0]],
            "the object of rows alone was due already, and the data waits out its grace"
        );
        sweep(&owner, past_grace(unnamed_since)).await;
        (objects[0], objects[1])
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
    assert_eq!(owner.metrics().fresh_objects_proving_value(), 0);
    assert_ne!(data, confirmation);
}
