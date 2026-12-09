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

#[compio::test]
async fn given_a_placing_primary_when_the_upload_path_hands_it_placed_requests_should_commit_them()
{
    let (directory, mut partition) = Box::pin(placing_primary()).await;
    let config = repair_config();

    for (request, count) in [(1, 2), (2, 3)] {
        let placed = placed_client_request(&partition, request, count);
        Box::pin(partition.on_placed_request(placed, None)).await;
        assert_eq!(
            partition.consensus().sequencer().current_sequence(),
            request,
            "the placed request became a prepare"
        );
        partition.consensus().advance_commit_max(request);
        Box::pin(settle_partition_io(&mut partition, &config)).await;
    }

    assert_eq!(partition.offset.load(Ordering::Acquire), 4);
    let stored: Vec<_> = segment_file_bytes(directory.path())
        .iter()
        .flat_map(|bytes| placed_batches_in(bytes))
        .map(|placed| {
            (
                placed.header.base_offset,
                placed.header.message_count,
                placed.placement.position,
            )
        })
        .collect();
    assert_eq!(stored, [(0, 2, 4096), (2, 3, 8192)]);
}

/// A send that still carries its messages was stored nowhere, and a
/// placing partition has no place for the messages.
#[compio::test]
async fn given_a_placing_primary_when_a_send_arrives_with_its_messages_should_admit_nothing() {
    let (_directory, mut partition) = Box::pin(placing_primary()).await;
    let config = repair_config();
    let whole = checksumless_send_request(partition.namespace(), 1).transmute_header(
        |mut header, next: &mut RoutedRequestHeader| {
            header.metadata_watermark = partition.required_metadata_frontier;
            *next = header;
        },
    );

    Box::pin(partition.on_request(whole, None)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.consensus().sequencer().current_sequence(), 0);
    assert_eq!(partition.dirty_offset.load(Ordering::Relaxed), 0);
}

#[compio::test]
async fn given_a_primary_of_whole_batches_when_a_placed_request_arrives_should_admit_nothing() {
    let config = repair_config();
    let (_directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 1)).await;
    let placed = placed_client_request(&partition, 1, 1);

    Box::pin(partition.on_placed_request(placed, None)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.consensus().sequencer().current_sequence(), 0);
}

/// Only a placed batch for this partition goes in through the placed entry.
#[compio::test]
async fn given_a_placing_primary_when_the_placed_entry_gets_another_body_should_admit_nothing() {
    let (_directory, mut partition) = Box::pin(placing_primary()).await;
    let config = repair_config();
    let whole = checksumless_send_request(partition.namespace(), 1);
    let mut damaged = placed_client_request(&partition, 1, 1);
    damaged.as_mut_slice()[size_of::<RoutedRequestHeader>() + COMMAND_HEADER_SIZE + 16] ^= 1;
    let elsewhere = IggyNamespace::new(1, 1, 5);
    let elsewhere_send = checksumless_send_request(elsewhere, 1).transmute_header(
        |mut header, next: &mut RoutedRequestHeader| {
            header.group = partition.namespace().inner();
            *next = header;
        },
    );
    let elsewhere_blob = server_common::send_messages::admitted_blob(&elsewhere_send).unwrap();
    let other_partition = server_common::send_messages::place_request(
        &elsewhere_send,
        Placement::of(7, 0, elsewhere_blob, 0),
    )
    .unwrap();

    for request in [whole, damaged, other_partition] {
        Box::pin(partition.on_placed_request(request, None)).await;
        Box::pin(settle_partition_io(&mut partition, &config)).await;
    }

    assert_eq!(partition.consensus().sequencer().current_sequence(), 0);
}

/// The messages of a placed batch are in the object store, and a poll puts
/// the batch back together byte for byte.
#[compio::test]
async fn given_the_same_batches_placed_when_polling_should_return_the_bytes_of_a_partition_of_whole_batches()
 {
    let (whole, placed, object) = whole_and_placed(RECEIVER_OPS);
    let expected = Box::pin(polls_of_whole_batches(&whole)).await;
    assert_eq!(expected[0].0, Some(RECEIVER_OPS - 1));
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    super::remote_poll::attach(&mut partition, Box::pin(store_with(object)).await);
    assert_eq!(
        partition.log.segments().len(),
        3,
        "the batches span segments"
    );

    let polled = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

    assert_eq!(polled, expected);
}

/// Whatever the cache keeps of what it fetches, it holds what the shard
/// uploaded.
#[compio::test]
async fn given_a_fresh_object_this_shard_stored_when_polling_should_not_ask_the_store() {
    for cache_bytes in [0, 64 * 1024 * 1024] {
        let (whole, placed, object) = whole_and_placed(RECEIVER_OPS);
        let expected = Box::pin(polls_of_whole_batches(&whole)).await;
        let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
        let remote = Rc::new(
            crate::RemoteSegments::new(Rc::new(NoStore), super::remote_poll::layout())
                .with_cache(Rc::new(NoStore), &read_cache(cache_bytes)),
        );
        remote.cache_fresh_object(FRESH_OBJECT, object, std::iter::empty());
        partition.set_remote_segments(remote);

        let polled = Box::pin(super::remote_poll::polled_all(&mut partition)).await;

        assert_eq!(polled, expected, "a cache of {cache_bytes} bytes");
    }
}

async fn poll_error(partition: &mut IggyPartition<IggyMessageBus>) -> IggyError {
    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(0), 10, false);
    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute()
        .await;
    assert_eq!(result.message_count, 0);
    result.read_error.unwrap()
}

/// A poll that skipped the batch would hand the consumer a gap.
#[compio::test]
async fn given_messages_that_are_not_the_placed_ones_when_polling_should_fail_the_read() {
    let (_whole, placed, object) = whole_and_placed(2);
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    let mut damaged = object.to_vec();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    super::remote_poll::attach(&mut partition, Box::pin(store_with(damaged.into())).await);

    assert_eq!(
        Box::pin(poll_error(&mut partition)).await,
        IggyError::TieredReadFailed
    );
}

#[compio::test]
async fn given_a_missing_fresh_object_when_polling_should_fail_the_read() {
    let (_whole, placed, _object) = whole_and_placed(2);
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    super::remote_poll::attach(&mut partition, Rc::new(NoStore));

    assert_eq!(
        Box::pin(poll_error(&mut partition)).await,
        IggyError::TieredReadFailed
    );
}

/// A shard connects its store a moment after it starts.
#[compio::test]
async fn given_no_store_yet_when_polling_should_ask_for_a_retry() {
    let (_whole, placed, _object) = whole_and_placed(2);
    let (_directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;

    assert_eq!(
        Box::pin(poll_error(&mut partition)).await,
        IggyError::TransientNotAccepted
    );
}
