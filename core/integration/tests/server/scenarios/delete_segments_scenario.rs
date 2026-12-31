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

use super::{CONVERGENCE_TIMEOUT, RETRY_INTERVAL};
use bytes::Bytes;
use iggy::prelude::*;
use iggy_common::Credentials;
use integration::harness::disk::segment_length;
use integration::harness::{TestHarness, fetch_sections};
use secrecy::SecretString;
use std::fs::{metadata, read_dir};
use std::path::Path;
use std::str::FromStr;
use std::time::{Duration, Instant};

const STREAM_NAME: &str = "test_stream";
const TOPIC_NAME: &str = "test_topic";
const PARTITION_ID: u32 = 0;
const LOG_EXTENSION: &str = "log";
const INDEX_EXTENSION: &str = "index";

/// Smallest segment a topic may declare (`iggy_common::MIN_TOPIC_SEGMENT_SIZE`).
/// The layout below is built around it: a segment size is a per-topic creation
/// option now, and sub-MiB values are refused at admission, so the message
/// volume carries what a 5 KiB segment used to.
const SEGMENT_SIZE: u64 = 1024 * 1024;

/// The server persists the actual `SendMessages` batch framing: a 256-byte
/// command header per append (each send below is a single-message batch) plus
/// a 48-byte per-message header, and a 24-byte sparse index entry per flush
/// (one per message with `messages_required_to_save` = 1). See
/// `server_common::send_messages` and `stream_size_validation_scenario`.
///
/// Sized so five messages seal a [`SEGMENT_SIZE`] segment and four do not:
/// 4 * 220304 = 881216 < 1 MiB <= 5 * 220304 = 1101520. Must stay a multiple
/// of 4, since `send_messages` fills the payload with a 4-byte pattern.
const PAYLOAD_SIZE: usize = 220_000;
const NG_BATCH_HEADER_SIZE: u64 = 256;
const NG_MESSAGE_HEADER_SIZE: u64 = 48;
const MESSAGE_ON_DISK_SIZE: u64 =
    NG_BATCH_HEADER_SIZE + NG_MESSAGE_HEADER_SIZE + PAYLOAD_SIZE as u64;
const INDEX_SIZE_PER_MSG: u64 = 24;
const TOTAL_MESSAGES: u32 = 25;
/// The default 1 MiB reply holds only part of the fixture. The server caps a reply at 16 MiB
/// (`deferred_poll_max_read_bytes`), which holds all [`TOTAL_MESSAGES`].
const POLL_ALL_MAX_BYTES: u32 = 16 * 1024 * 1024;

/// 5 sealed segments (5 msgs each at 220304B on disk; the post-append size
/// check seals at 1101520B >= 1MiB) + 1 empty active segment at offset 25.
const EXPECTED_SEGMENT_OFFSETS: &[u64] = &[0, 5, 10, 15, 20, 25];
const MSGS_PER_SEALED_SEGMENT: u64 = 5;

/// Topic knobs the on-disk layout assertions depend on: segments that roll
/// every five messages, and a flush per message so an append is in the
/// segment (and its 24-byte index entry) before the next assertion reads it.
fn layout_topic_options() -> TopicCreateOptions {
    TopicCreateOptions {
        partitions_count: Some(1),
        message_expiry: Some(IggyExpiry::NeverExpire),
        segment_size: Some(IggyByteSize::from(SEGMENT_SIZE)),
        durability: iggy_common::Durability::Persisted,
        messages_required_to_save: Some(1),
        ..TopicCreateOptions::default()
    }
}

/// Single consumer barrier: oldest-first deletion, barrier advancement, and edge cases.
///
/// Covers: barrier blocks deletion, advancing barrier releases segments, delete(0) no-op,
/// `delete(u32::MAX)` bulk, consumer not stuck after deletion, error cases for invalid IDs.
pub async fn run(harness: &mut TestHarness, restart_server: bool) {
    let client = build_root_client(harness);
    client.connect().await.unwrap();
    let data_path = harness.server().data_path().clone();

    let (stream_ident, topic_ident, partition_path) =
        create_filled_topic(&client, &data_path).await;

    // --- Verify exact segment layout ---
    assert_initial_layout(&client, &stream_ident, &topic_ident, &partition_path).await;

    // --- Consumer offset barrier ---
    //
    // stored_offset = 5 (start of segment 1). Segment 0 end_offset = 4 <= 5 → deletable.
    // Segment 1 end_offset = 9 > 5 → protected by barrier.
    let consumer = Consumer {
        kind: ConsumerKind::Consumer,
        id: Identifier::numeric(1).unwrap(),
    };
    delete_up_to_barrier(
        harness,
        &client,
        &stream_ident,
        &topic_ident,
        &consumer,
        &partition_path,
        restart_server,
    )
    .await;

    let seg1_end_offset = EXPECTED_SEGMENT_OFFSETS[2] - 1; // 9
    // --- Advance consumer past segment 1, delete it ---
    store_offset(
        &client,
        &consumer,
        &stream_ident,
        &topic_ident,
        seg1_end_offset,
    )
    .await;

    client
        .delete_segments(&stream_ident, &topic_ident, PARTITION_ID, 1)
        .await
        .unwrap();
    maybe_restart(harness, &client, restart_server).await;

    await_segment_layout(&partition_path, &EXPECTED_SEGMENT_OFFSETS[2..]).await;
    assert_segment_file_sizes(&partition_path, &EXPECTED_SEGMENT_OFFSETS[2..]);
    await_polled_offsets(
        &client,
        &stream_ident,
        &topic_ident,
        (2 * MSGS_PER_SEALED_SEGMENT..u64::from(TOTAL_MESSAGES)).collect::<Vec<_>>(),
        "Messages 10..25 survive",
    )
    .await;

    // After deleting segments 0 and 1 (10 messages removed): current_offset
    // must still be 24, not messages_count - 1 (14).
    assert_offset_after_second_deletion(
        &client,
        &stream_ident,
        &topic_ident,
        &consumer,
        seg1_end_offset,
    )
    .await;

    // --- Consumer not stuck ---
    assert_next_poll_resumes_after_stored(&client, &stream_ident, &topic_ident, &consumer).await;

    // --- delete(0) is a no-op ---
    client
        .delete_segments(&stream_ident, &topic_ident, PARTITION_ID, 0)
        .await
        .unwrap();
    assert_layout_stable(&partition_path, &EXPECTED_SEGMENT_OFFSETS[2..]).await;
    assert_segment_file_sizes(&partition_path, &EXPECTED_SEGMENT_OFFSETS[2..]);

    // --- delete(u32::MAX) with consumer past all sealed segments ---
    delete_every_sealed_segment(
        harness,
        &client,
        &stream_ident,
        &topic_ident,
        &consumer,
        &partition_path,
        restart_server,
    )
    .await;

    // --- Error cases: deletes on unknown targets must be rejected ---
    assert_unknown_targets_refused(&client, &stream_ident, &topic_ident).await;

    // Cleanup
    client
        .delete_topic(&stream_ident, &topic_ident)
        .await
        .unwrap();
    client.delete_stream(&stream_ident).await.unwrap();
}

/// Stores the offset at the start of segment 1, deletes segment 0 and checks that the stored
/// offset keeps segment 1 from deletion.
async fn delete_up_to_barrier(
    harness: &mut TestHarness,
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    consumer: &Consumer,
    partition_path: &str,
    restart_server: bool,
) {
    let stored_offset = EXPECTED_SEGMENT_OFFSETS[1]; // 5
    store_offset(client, consumer, stream_ident, topic_ident, stored_offset).await;

    // --- Delete 1 oldest segment ---
    client
        .delete_segments(stream_ident, topic_ident, PARTITION_ID, 1)
        .await
        .unwrap();
    maybe_restart(harness, client, restart_server).await;

    await_segment_layout(partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]).await;
    assert_segment_file_sizes(partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]);
    await_polled_offsets(
        client,
        stream_ident,
        topic_ident,
        (MSGS_PER_SEALED_SEGMENT..u64::from(TOTAL_MESSAGES)).collect::<Vec<_>>(),
        "Messages in the remaining segments survive",
    )
    .await;

    // After deleting segment 0 (5 messages removed): current_offset must still
    // reflect the true partition max (24), not messages_count - 1 (19).
    assert_offset_after_first_deletion(client, stream_ident, topic_ident, consumer, stored_offset)
        .await;

    // --- Barrier prevents deletion ---
    client
        .delete_segments(stream_ident, topic_ident, PARTITION_ID, 1)
        .await
        .unwrap();
    maybe_restart(harness, client, restart_server).await;

    assert_layout_stable(partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]).await;
    assert_segment_file_sizes(partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]);
}

/// The partition has the expected segments and sizes, and every message reads back.
async fn assert_initial_layout(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    partition_path: &str,
) {
    let segment_offsets = get_sorted_segment_offsets(partition_path);
    assert_eq!(
        segment_offsets, EXPECTED_SEGMENT_OFFSETS,
        "Segment layout must match calculated offsets"
    );
    assert_segment_file_sizes(partition_path, EXPECTED_SEGMENT_OFFSETS);

    let all_offsets = poll_all_offsets(client, stream_ident, topic_ident).await;
    let expected_offsets: Vec<u64> = (0..u64::from(TOTAL_MESSAGES)).collect();
    assert_eq!(all_offsets, expected_offsets);
}

/// A `next` poll of the consumer starts at the first segment that is left.
async fn assert_next_poll_resumes_after_stored(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    consumer: &Consumer,
) {
    let polled_next = client
        .poll_messages(
            stream_ident,
            topic_ident,
            PARTITION_ID,
            consumer,
            &PollingStrategy::next(),
            PollOptions {
                count: 100,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        polled_next.messages[0].header.offset, EXPECTED_SEGMENT_OFFSETS[2],
        "Next poll resumes at offset 10 (first message after stored_offset 9)"
    );
}

/// With the consumer past every sealed segment, deleting all of them leaves only the active segment
/// and its messages.
async fn delete_every_sealed_segment(
    harness: &mut TestHarness,
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    consumer: &Consumer,
    partition_path: &str,
    restart_server: bool,
) {
    store_offset(
        client,
        consumer,
        stream_ident,
        topic_ident,
        u64::from(TOTAL_MESSAGES - 1),
    )
    .await;

    client
        .delete_segments(stream_ident, topic_ident, PARTITION_ID, u32::MAX)
        .await
        .unwrap();
    maybe_restart(harness, client, restart_server).await;

    let active_segment_offset = *EXPECTED_SEGMENT_OFFSETS.last().unwrap();
    await_segment_layout(partition_path, std::slice::from_ref(&active_segment_offset)).await;
    assert_no_orphaned_segment_files(partition_path, 1).await;
    assert_segment_file_sizes(partition_path, std::slice::from_ref(&active_segment_offset));
    await_polled_offsets(
        client,
        stream_ident,
        topic_ident,
        (active_segment_offset..u64::from(TOTAL_MESSAGES)).collect::<Vec<_>>(),
        "Messages in the active segment survive",
    )
    .await;
}

/// After the first deletion, the stored offset stays and the current offset is still the last
/// offset of the partition.
async fn assert_offset_after_first_deletion(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    consumer: &Consumer,
    stored_offset: u64,
) {
    let max_offset = u64::from(TOTAL_MESSAGES - 1);
    // Short poll, not a one-shot read: the restart cells reconnect, and a
    // read issued before the SDK settles on the leader can land on a replica
    // that has not applied the offset op yet, which answers "no offset"
    // rather than redirecting. Measured sub-millisecond on every converging
    // run, so 2s is a transient allowance -- an offset that is genuinely
    // gone still fails here.
    let offset_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let offset_info = loop {
        // A read racing the SDK's post-restart re-sign-in answers
        // `Unauthenticated`; retry it inside the window like an absent
        // offset rather than panicking on the Result.
        if let Ok(Some(info)) = client
            .get_consumer_offset(consumer, stream_ident, topic_ident, Some(PARTITION_ID))
            .await
        {
            break info;
        }
        assert!(
            std::time::Instant::now() < offset_deadline,
            "consumer offset must exist after segment deletion"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    };
    assert_eq!(offset_info.stored_offset, stored_offset);
    assert_eq!(
        offset_info.current_offset,
        max_offset,
        "current_offset must be {max_offset} (true partition max), \
         got {} (messages_count - 1 = {})",
        offset_info.current_offset,
        u64::from(TOTAL_MESSAGES) - MSGS_PER_SEALED_SEGMENT - 1,
    );
}

/// After the second deletion, the stored offset stays and the current offset is still the last
/// offset of the partition.
async fn assert_offset_after_second_deletion(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    consumer: &Consumer,
    stored_offset: u64,
) {
    let max_offset = u64::from(TOTAL_MESSAGES - 1);
    let offset_info = client
        .get_consumer_offset(consumer, stream_ident, topic_ident, Some(PARTITION_ID))
        .await
        .unwrap()
        .expect("consumer offset must exist after second deletion");
    assert_eq!(offset_info.stored_offset, stored_offset);
    assert_eq!(
        offset_info.current_offset,
        max_offset,
        "current_offset must remain {max_offset} after deleting two segments, \
         got {} (messages_count - 1 = {})",
        offset_info.current_offset,
        u64::from(TOTAL_MESSAGES) - 2 * MSGS_PER_SEALED_SEGMENT - 1,
    );
}

/// Deleting segments of an unknown stream, topic or partition fails.
async fn assert_unknown_targets_refused(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
) {
    assert!(
        client
            .delete_segments(
                &Identifier::numeric(999).unwrap(),
                topic_ident,
                PARTITION_ID,
                1,
            )
            .await
            .is_err(),
        "Non-existent stream"
    );
    assert!(
        client
            .delete_segments(
                stream_ident,
                &Identifier::numeric(999).unwrap(),
                PARTITION_ID,
                1,
            )
            .await
            .is_err(),
        "Non-existent topic"
    );
    assert!(
        client
            .delete_segments(stream_ident, topic_ident, 999, 1)
            .await
            .is_err(),
        "Non-existent partition"
    );
}

/// No consumers — no barrier: sealed segments are unconditionally deletable.
///
/// Deletes all 3 sealed segments one by one, verifying .log/.index file sizes and
/// surviving message offsets after each. Active segment is never deleted.
pub async fn run_no_consumers(harness: &mut TestHarness, restart_server: bool) {
    let client = build_root_client(harness);
    client.connect().await.unwrap();
    let data_path = harness.server().data_path().clone();

    let (stream_ident, topic_ident, partition_path) =
        create_filled_topic(&client, &data_path).await;

    // Capture the real layout rather than hardcoding boundaries: this path
    // only needs a sealed segment plus the active one.
    let layout = get_sorted_segment_offsets(&partition_path);
    assert!(
        layout.len() >= 2,
        "expected at least one sealed segment plus the active one, got {layout:?}"
    );
    assert_eq!(
        poll_all_offsets(&client, &stream_ident, &topic_ident).await,
        (0..u64::from(TOTAL_MESSAGES)).collect::<Vec<_>>()
    );

    // Delete the sealed segments one by one
    let sealed_count = layout.len() - 1;
    for i in 0..sealed_count {
        client
            .delete_segments(&stream_ident, &topic_ident, PARTITION_ID, 1)
            .await
            .unwrap();
        maybe_restart(harness, &client, restart_server).await;

        let first_surviving = layout[i + 1];
        // Deletion is asynchronous (metadata commit -> reconciler), so
        // converge before asserting.
        await_segment_layout(&partition_path, &layout[i + 1..]).await;
        await_polled_offsets(
            &client,
            &stream_ident,
            &topic_ident,
            (first_surviving..u64::from(TOTAL_MESSAGES)).collect(),
            &format!("Messages from offset {first_surviving} onward survive"),
        )
        .await;
    }

    // Only the active segment remains — delete is a no-op
    let active = *layout.last().expect("layout is non-empty");
    await_segment_layout(&partition_path, std::slice::from_ref(&active)).await;
    assert_no_orphaned_segment_files(&partition_path, 1).await;

    client
        .delete_segments(&stream_ident, &topic_ident, PARTITION_ID, 1)
        .await
        .unwrap();

    await_segment_layout(&partition_path, std::slice::from_ref(&active)).await;
    await_polled_offsets(
        &client,
        &stream_ident,
        &topic_ident,
        (active..u64::from(TOTAL_MESSAGES)).collect(),
        "Active segment messages still pollable",
    )
    .await;

    // Cleanup
    client
        .delete_topic(&stream_ident, &topic_ident)
        .await
        .unwrap();
    client.delete_stream(&stream_ident).await.unwrap();
}

/// Single consumer group barrier with message-by-message progression.
///
pub async fn run_fetch_after_retention(harness: &TestHarness) {
    const MAX_WAIT: Duration = Duration::from_secs(2);
    const EARLY_TOLERANCE: Duration = Duration::from_millis(100);
    let client = harness.root_client().await.unwrap();
    let stream = client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream_id = Identifier::named(STREAM_NAME).unwrap();
    let topic = client
        .create_topic(&stream_id, TOPIC_NAME, &layout_topic_options())
        .await
        .unwrap();
    let topic_id = Identifier::named(TOPIC_NAME).unwrap();
    send_messages(&client, &stream_id, &topic_id, TOTAL_MESSAGES).await;
    let path = partition_path(&harness.server().data_path(), stream.id, topic.id);
    let retained_start = u64::from(TOTAL_MESSAGES);
    let layout = get_sorted_segment_offsets(&path);
    assert_eq!(
        layout.last(),
        Some(&retained_start),
        "the fixture leaves an empty active segment"
    );
    client
        .delete_segments(&stream_id, &topic_id, PARTITION_ID, u32::MAX)
        .await
        .unwrap();
    await_segment_layout(&path, &[retained_start]).await;

    let consumer = Consumer::default();
    let sections = fetch_sections(
        &client,
        &stream_id,
        &topic_id,
        &[(PARTITION_ID, PollingStrategy::offset(0))],
        &consumer,
        PollOptions {
            count: 1,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        },
    )
    .await
    .unwrap();
    assert_eq!(sections.len(), 1, "the expired start must be advanced once");
    let section = &sections[0];
    assert_eq!(section.next_offset, retained_start);
    assert_eq!(section.decode().unwrap().messages, [] as [IggyMessage; 0]);
    let started = Instant::now();
    let continued = fetch_sections(
        &client,
        &stream_id,
        &topic_id,
        &[(
            PARTITION_ID,
            PollingStrategy::continuation(
                PARTITION_ID,
                PollingKind::Offset,
                section.next_offset,
                section.context,
            ),
        )],
        &consumer,
        PollOptions {
            count: 1,
            ..PollOptions::wait(MAX_WAIT.into())
        },
    )
    .await
    .unwrap();
    assert!(continued.is_empty());
    assert!(
        started.elapsed() >= MAX_WAIT.checked_sub(EARLY_TOLERANCE).unwrap(),
        "the continued fetch must park at the retained start instead of busy-looping"
    );
}

/// Polls one message at a time (next + `auto_commit`), attempts `delete_segments(u32::MAX)` after
/// each poll. Verifies that each sealed segment is released exactly when the committed offset
/// reaches its `end_offset` — not one message earlier, not one later.
///
/// No `restart_server` variant — 25 `delete_segments` calls would mean 25 restarts.
pub async fn run_consumer_group_barrier(client: &IggyClient, data_path: &Path) {
    let (stream_ident, topic_ident, partition_path) = create_filled_topic(client, data_path).await;

    assert_eq!(
        get_sorted_segment_offsets(&partition_path),
        EXPECTED_SEGMENT_OFFSETS
    );
    assert_segment_file_sizes(&partition_path, EXPECTED_SEGMENT_OFFSETS);

    // Use high-level consumer group API: auto-creates group, auto-joins, auto-commits
    let mut consumer = client
        .consumer_group("test_group", STREAM_NAME, TOPIC_NAME)
        .unwrap()
        .create_consumer_group_if_not_exists()
        .polling_strategy(PollingStrategy::next())
        .poll_options(PollOptions {
            count: 1,
            commit: CommitPolicy::Auto(AutoCommit {
                interval: None,
                every: Some(CommitEvery::Message),
                after: CommitAfter::Delivery,
            }),
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .build();
    consumer.init().await.unwrap();

    let group_details = client
        .get_consumer_group(
            &stream_ident,
            &topic_ident,
            &Identifier::named("test_group").unwrap(),
        )
        .await
        .unwrap()
        .expect("test_group must exist");
    let group_consumer_ref = Consumer {
        kind: ConsumerKind::ConsumerGroup,
        id: Identifier::numeric(group_details.id).unwrap(),
    };

    let mut expected_segments = EXPECTED_SEGMENT_OFFSETS.to_vec();

    for offset in 0..u64::from(TOTAL_MESSAGES) {
        use futures::StreamExt;
        let message = consumer
            .next()
            .await
            .expect("stream ended prematurely")
            .unwrap();

        assert_eq!(
            message.message.header.offset, offset,
            "Expected message at offset {offset}"
        );

        delete_and_check_layout(
            client,
            &group_consumer_ref,
            &stream_ident,
            &topic_ident,
            &partition_path,
            &mut expected_segments,
            offset,
        )
        .await;
    }

    assert_eq!(
        expected_segments,
        [*EXPECTED_SEGMENT_OFFSETS.last().unwrap()],
        "Only active segment remains after consuming all messages"
    );
    assert_no_orphaned_segment_files(&partition_path, 1).await;

    // Cleanup: consumer group auto-managed, just delete stream resources
    drop(consumer);
    client
        .delete_topic(&stream_ident, &topic_ident)
        .await
        .unwrap();
    client.delete_stream(&stream_ident).await.unwrap();
}

/// Deletes what the committed `offset` releases and checks that exactly the
/// expected segments remain.
async fn delete_and_check_layout(
    client: &IggyClient,
    group_consumer: &Consumer,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    partition_path: &str,
    expected_segments: &mut Vec<u64>,
    offset: u64,
) {
    // The auto-commit store is issued by a detached SDK task; sync on the
    // server-visible offset so the delete below resolves against it.
    await_stored_offset(client, group_consumer, stream_ident, topic_ident, offset).await;

    let segments_before = expected_segments.len();
    while expected_segments.len() >= 2 {
        let seg_end = expected_segments[1] - 1;
        if segment_deletable(seg_end, offset) {
            expected_segments.remove(0);
        } else {
            break;
        }
    }
    let boundary_crossed = expected_segments.len() != segments_before;

    client
        .delete_segments(stream_ident, topic_ident, PARTITION_ID, u32::MAX)
        .await
        .unwrap();

    // "Not one message later": a crossing must free the segment. "Not one
    // earlier": the message just before a boundary must leave the layout
    // untouched, checked with a settle so an erroneous async deletion
    // would be caught.
    let next_boundary_is_adjacent =
        expected_segments.len() >= 2 && offset + 1 == expected_segments[1] - 1;
    if boundary_crossed {
        await_segment_layout(partition_path, expected_segments).await;
    } else if next_boundary_is_adjacent {
        assert_layout_stable(partition_path, expected_segments).await;
    } else {
        assert_eq!(
            get_sorted_segment_offsets(partition_path),
            *expected_segments,
            "After consuming offset {offset}"
        );
    }
    assert_segment_file_sizes(partition_path, expected_segments);
}

/// Multiple consumers: the slowest consumer gates deletion for all.
///
/// A consumer group ("fast") has consumed everything. A standalone consumer ("slow") lags behind.
/// The barrier is `min(fast, slow)`, so deletion is entirely gated by the slow consumer.
/// Advances the slow consumer through each segment boundary, verifying that segments are
/// released only when `segment_deletable(seg_end, barrier)` becomes true.
pub async fn run_multi_consumer_barrier(harness: &mut TestHarness, restart_server: bool) {
    let client = build_root_client(harness);
    client.connect().await.unwrap();
    let data_path = harness.server().data_path().clone();

    let (stream_ident, topic_ident, partition_path) =
        create_filled_topic(&client, &data_path).await;

    assert_eq!(
        get_sorted_segment_offsets(&partition_path),
        EXPECTED_SEGMENT_OFFSETS
    );

    // --- Fast consumer group: poll all messages with auto_commit via high-level API ---
    drain_with_fast_group(&client, &stream_ident, &topic_ident).await;

    // --- Set up slow standalone consumer: store offset at 0 ---
    let slow_consumer = Consumer {
        kind: ConsumerKind::Consumer,
        id: Identifier::numeric(1).unwrap(),
    };
    store_offset(&client, &slow_consumer, &stream_ident, &topic_ident, 0).await;

    let seg0_end = EXPECTED_SEGMENT_OFFSETS[1] - 1;
    let seg1_end = EXPECTED_SEGMENT_OFFSETS[2] - 1;
    let seg1_mid = u64::midpoint(EXPECTED_SEGMENT_OFFSETS[1], seg1_end);
    let last_sealed_end = *EXPECTED_SEGMENT_OFFSETS.last().unwrap() - 1;
    let active_only = [*EXPECTED_SEGMENT_OFFSETS.last().unwrap()];

    await_stored_offset(&client, &slow_consumer, &stream_ident, &topic_ident, 0).await;

    // Phase 1: barrier=min(fast, 0)=0 → first sealed segment protected
    assert!(!segment_deletable(seg0_end, 0));
    client
        .delete_segments(&stream_ident, &topic_ident, PARTITION_ID, u32::MAX)
        .await
        .unwrap();
    maybe_restart(harness, &client, restart_server).await;
    assert_layout_stable(&partition_path, EXPECTED_SEGMENT_OFFSETS).await;

    // Phase 2: slow→seg0_end, barrier=seg0_end → seg0 released
    assert!(segment_deletable(seg0_end, seg0_end));
    store_slow_offset_and_delete(
        harness,
        &client,
        &slow_consumer,
        &stream_ident,
        &topic_ident,
        seg0_end,
        restart_server,
    )
    .await;
    await_segment_layout(&partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]).await;

    // Phase 3: slow→mid-seg1, barrier below seg1_end → seg1 protected
    assert!(!segment_deletable(seg1_end, seg1_mid));
    store_slow_offset_and_delete(
        harness,
        &client,
        &slow_consumer,
        &stream_ident,
        &topic_ident,
        seg1_mid,
        restart_server,
    )
    .await;
    assert_layout_stable(&partition_path, &EXPECTED_SEGMENT_OFFSETS[1..]).await;

    // Phase 4: slow→seg1_end, barrier=seg1_end → seg1 released
    assert!(segment_deletable(seg1_end, seg1_end));
    store_slow_offset_and_delete(
        harness,
        &client,
        &slow_consumer,
        &stream_ident,
        &topic_ident,
        seg1_end,
        restart_server,
    )
    .await;
    await_segment_layout(&partition_path, &EXPECTED_SEGMENT_OFFSETS[2..]).await;

    // Phase 5: slow→last sealed end → every sealed segment released
    assert!(segment_deletable(last_sealed_end, last_sealed_end));
    store_slow_offset_and_delete(
        harness,
        &client,
        &slow_consumer,
        &stream_ident,
        &topic_ident,
        last_sealed_end,
        restart_server,
    )
    .await;
    await_segment_layout(&partition_path, &active_only).await;
    assert_no_orphaned_segment_files(&partition_path, 1).await;

    client
        .delete_topic(&stream_ident, &topic_ident)
        .await
        .unwrap();
    client.delete_stream(&stream_ident).await.unwrap();
}

/// Consumes every message through the "fast" group with auto-commit and waits until its offset is
/// stored.
async fn drain_with_fast_group(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
) {
    let mut fast_consumer = client
        .consumer_group("fast_group", STREAM_NAME, TOPIC_NAME)
        .unwrap()
        .create_consumer_group_if_not_exists()
        .polling_strategy(PollingStrategy::offset(0))
        .poll_options(PollOptions {
            count: TOTAL_MESSAGES,
            commit: CommitPolicy::OnRead,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .build();
    fast_consumer.init().await.unwrap();

    {
        use futures::StreamExt;
        let mut consumed = 0u32;
        while let Some(msg) = fast_consumer.next().await {
            msg.unwrap();
            consumed += 1;
            if consumed >= TOTAL_MESSAGES {
                break;
            }
        }
        assert_eq!(consumed, TOTAL_MESSAGES);
    }

    // Stop polling before restarts so teardown cannot cancel a group rejoin.
    fast_consumer.shutdown().await.unwrap();
    drop(fast_consumer);

    let fast_group_details = client
        .get_consumer_group(
            stream_ident,
            topic_ident,
            &Identifier::named("fast_group").unwrap(),
        )
        .await
        .unwrap()
        .expect("fast_group must exist");
    let fast_group_ref = Consumer {
        kind: ConsumerKind::ConsumerGroup,
        id: Identifier::numeric(fast_group_details.id).unwrap(),
    };
    await_stored_offset(
        client,
        &fast_group_ref,
        stream_ident,
        topic_ident,
        u64::from(TOTAL_MESSAGES - 1),
    )
    .await;
}

/// Moves the slow consumer to `offset`, waits until the server stores it, asks for segment
/// deletion and restarts the server if `restart_server` holds.
async fn store_slow_offset_and_delete(
    harness: &mut TestHarness,
    client: &IggyClient,
    slow_consumer: &Consumer,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    offset: u64,
    restart_server: bool,
) {
    store_offset(client, slow_consumer, stream_ident, topic_ident, offset).await;
    await_stored_offset(client, slow_consumer, stream_ident, topic_ident, offset).await;
    client
        .delete_segments(stream_ident, topic_ident, PARTITION_ID, u32::MAX)
        .await
        .unwrap();
    maybe_restart(harness, client, restart_server).await;
}

/// Stores `offset` for `consumer` in partition `PARTITION_ID`.
async fn store_offset(
    client: &IggyClient,
    consumer: &Consumer,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    offset: u64,
) {
    client
        .store_consumer_offset(
            consumer,
            stream_ident,
            topic_ident,
            Some(PARTITION_ID),
            offset,
        )
        .await
        .unwrap();
}

/// Wait until the server-visible stored offset for `consumer` reaches
/// `expected`. Auto-commit stores are issued by a detached SDK task and
/// applied on the partition's owning shard, so the only ordering guarantee
/// is convergence of this read path -- the same state the deletion barrier
/// consults. Legacy applies synchronously and converges on the first poll.
async fn await_stored_offset(
    client: &IggyClient,
    consumer: &Consumer,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    expected: u64,
) {
    for _ in 0..200 {
        if client
            .get_consumer_offset(consumer, stream_ident, topic_ident, Some(PARTITION_ID))
            .await
            .unwrap()
            .is_some_and(|info| info.stored_offset >= expected)
        {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("stored offset did not reach {expected} within timeout");
}

/// Wait for the partition's on-disk segment layout to converge to `expected`.
///
/// `DeleteSegments` is eventually-consistent: the client call returns after
/// the metadata `TruncatePartition` commit, and the partition reconciler
/// performs the on-disk deletion on its next pass.
async fn await_segment_layout(partition_path: &str, expected: &[u64]) {
    for _ in 0..200 {
        if get_sorted_segment_offsets(partition_path).as_slice() == expected {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(
        get_sorted_segment_offsets(partition_path).as_slice(),
        expected,
        "segment layout did not converge within timeout"
    );
}

/// Assert the layout stays at `expected` when no deletion must happen.
///
/// Sleeps past a reconciler pass first, since an erroneous deletion would
/// land asynchronously.
async fn assert_layout_stable(partition_path: &str, expected: &[u64]) {
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    assert_eq!(
        get_sorted_segment_offsets(partition_path).as_slice(),
        expected,
        "segment layout must remain unchanged"
    );
}

/// Bounce the server and hand back a client that is connected to the new
/// process.
///
/// `TestHarness::restart_server` cycles the clients it owns (disconnect, then
/// connect once the process is back); this scenario builds its own, so it has to
/// be cycled explicitly. The disconnect is the part that matters: the client
/// cannot notice the socket died on its own, so it still reports
/// `Authenticated`, `connect` short-circuits as a no-op, and the first real call
/// fails. `TcpClient::send_raw` deliberately does not retry that -- it drops the
/// connection and returns `Disconnected` for the caller to handle, because a
/// late reply would desync framing.
///
/// Reconnecting is retried rather than attempted once: `ServerHandle::start`
/// only spawns the process, so the listener is not up yet, and a boot replaying
/// this scenario's WAL takes longer than any fixed sleep worth hard-coding.
async fn maybe_restart(harness: &mut TestHarness, client: &IggyClient, restart_server: bool) {
    if !restart_server {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        return;
    }

    let _ = client.disconnect().await;
    harness.restart_server().await.unwrap();

    let deadline = tokio::time::Instant::now() + CONVERGENCE_TIMEOUT;
    loop {
        // `connect` re-authenticates from the embedded credentials, so a
        // successful ping means the shards are serving, not merely listening.
        if client.connect().await.is_ok() && client.ping().await.is_ok() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not serve again within {CONVERGENCE_TIMEOUT:?} of restart"
        );
        // Back to Disconnected, else the next `connect` no-ops on a half-open
        // connection and the ping keeps failing until the deadline.
        let _ = client.disconnect().await;
        tokio::time::sleep(RETRY_INTERVAL).await;
    }
}

/// Build a root client with SDK-level auto-reconnect and auto-sign-in.
///
/// Unlike `harness.tcp_root_client()` which does a one-shot `login_user()`, this embeds
/// credentials in the transport config so the SDK re-authenticates on reconnect.
fn build_root_client(harness: &TestHarness) -> IggyClient {
    let addr = harness.server().tcp_addr().unwrap();
    let interval = NonZeroIggyDuration::from_str("200ms").unwrap();
    IggyClient::builder()
        .with_tcp()
        .with_server_address(addr.to_string())
        .with_auto_sign_in(AutoLogin::Enabled(Credentials::UsernamePassword(
            DEFAULT_ROOT_USERNAME.to_string(),
            SecretString::from(DEFAULT_ROOT_PASSWORD),
        )))
        .with_reconnection_max_retries(Some(10))
        .with_reconnection_interval(interval)
        .with_reestablish_after(interval.get())
        .build()
        .unwrap()
}

/// Creates the stream and its topic with the layout options and sends every message. Returns
/// both identifiers and the directory of the partition.
async fn create_filled_topic(
    client: &IggyClient,
    data_path: &Path,
) -> (Identifier, Identifier, String) {
    let stream = client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let topic = client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &layout_topic_options(),
        )
        .await
        .unwrap();
    let stream_ident = Identifier::named(STREAM_NAME).unwrap();
    let topic_ident = Identifier::named(TOPIC_NAME).unwrap();
    send_messages(client, &stream_ident, &topic_ident, TOTAL_MESSAGES).await;
    let partition_path = partition_path(data_path, stream.id, topic.id);
    (stream_ident, topic_ident, partition_path)
}

fn partition_path(data_path: &Path, stream_id: u32, topic_id: u32) -> String {
    data_path
        .join(format!(
            "streams/{stream_id}/topics/{topic_id}/partitions/{PARTITION_ID}"
        ))
        .display()
        .to_string()
}

async fn send_messages(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    count: u32,
) {
    for i in 0..count {
        let payload = Bytes::from(format!("{i:04}").repeat(PAYLOAD_SIZE / 4));
        let message = IggyMessage::builder()
            .id(u128::from(i))
            .payload(payload)
            .build()
            .expect("Failed to create message");

        let mut messages = vec![message];
        client
            .send_messages(
                stream_ident,
                topic_ident,
                &Partitioning::partition_id(PARTITION_ID),
                &mut messages,
            )
            .await
            .unwrap();
    }
}

/// Polls all messages from offset 0 and returns their offsets in order.
/// Poll until exactly `expected` offsets survive, or panic after the deadline.
///
/// Deletion is a replicated watermark applied by each replica's reconciler on
/// its own tick, and the polled node need not be the node whose disk layout
/// the test just awaited (the client follows the cluster leader, which moves
/// on every restart under vsr). Converge instead of asserting one snapshot.
async fn await_polled_offsets(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
    expected: Vec<u64>,
    context: &str,
) {
    const DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
    const POLL: std::time::Duration = std::time::Duration::from_millis(100);
    let start = std::time::Instant::now();
    let mut polled = poll_all_offsets(client, stream_ident, topic_ident).await;
    while polled != expected && start.elapsed() < DEADLINE {
        tokio::time::sleep(POLL).await;
        polled = poll_all_offsets(client, stream_ident, topic_ident).await;
    }
    assert_eq!(polled, expected, "{context}");
}

async fn poll_all_offsets(
    client: &IggyClient,
    stream_ident: &Identifier,
    topic_ident: &Identifier,
) -> Vec<u64> {
    let consumer = Consumer {
        kind: ConsumerKind::Consumer,
        id: Identifier::numeric(99).unwrap(),
    };
    // An errored poll reads as "nothing yet" so the caller's retry loop keeps
    // going: the restart cells reconnect mid-scenario and the first poll after
    // the server returns can answer `Unauthenticated` while the SDK re-signs in.
    client
        .poll_messages(
            stream_ident,
            topic_ident,
            PARTITION_ID,
            &consumer,
            &PollingStrategy::offset(0),
            PollOptions {
                count: TOTAL_MESSAGES * 2,
                max_bytes: POLL_ALL_MAX_BYTES,
                ..PollOptions::default()
            },
        )
        .await
        .map_or_default(|polled| polled.messages.iter().map(|m| m.header.offset).collect())
}

/// Asserts that each segment's `.log` and `.index` files have the exact expected size.
/// Derives message count per segment from adjacent offsets and `TOTAL_MESSAGES`.
fn assert_segment_file_sizes(partition_path: &str, offsets: &[u64]) {
    for (i, &offset) in offsets.iter().enumerate() {
        let msg_count = if i + 1 < offsets.len() {
            offsets[i + 1] - offset
        } else {
            u64::from(TOTAL_MESSAGES) - offset
        };

        let log_path = format!("{partition_path}/{offset:0>20}.{LOG_EXTENSION}");
        let index_path = format!("{partition_path}/{offset:0>20}.{INDEX_EXTENSION}");

        let log_size =
            segment_length(Path::new(&log_path)).unwrap_or_else(|e| panic!("{log_path}: {e}"));
        let index_size = metadata(&index_path)
            .unwrap_or_else(|e| panic!("{index_path}: {e}"))
            .len();

        let expected_log = msg_count * MESSAGE_ON_DISK_SIZE;
        let expected_index = msg_count * INDEX_SIZE_PER_MSG;
        assert_eq!(
            log_size, expected_log,
            "Segment {offset}: log {log_size}B != expected {expected_log}B ({msg_count} msgs)"
        );
        assert_eq!(
            index_size, expected_index,
            "Segment {offset}: index {index_size}B != expected {expected_index}B ({msg_count} msgs)"
        );
    }
}

fn get_sorted_segment_offsets(partition_path: &str) -> Vec<u64> {
    let mut offsets: Vec<u64> = read_dir(partition_path).map_or_default(|entries| {
        entries
            .filter_map(|entry| {
                let entry = entry.ok()?;
                let path = entry.path();
                if path.extension().is_some_and(|ext| ext == LOG_EXTENSION) {
                    path.file_stem()
                        .and_then(|s| s.to_str())
                        .and_then(|s| s.parse::<u64>().ok())
                } else {
                    None
                }
            })
            .collect()
    });
    offsets.sort_unstable();
    offsets
}

/// Asserts no orphaned segment files remain after deletion, polling until the
/// counts converge or [`CONVERGENCE_TIMEOUT`] expires.
///
/// `get_sorted_segment_offsets` only checks .log files -- this additionally
/// verifies that the .index file count matches, catching stale .index files
/// left behind. The server unlinks a segment's .log and .index files across
/// separate awaits, so a layout that already converged on .log files can
/// transiently show one extra .index file.
async fn assert_no_orphaned_segment_files(partition_path: &str, expected_count: usize) {
    let deadline = std::time::Instant::now() + CONVERGENCE_TIMEOUT;
    loop {
        let log_count = count_files_with_ext(partition_path, LOG_EXTENSION);
        let index_count = count_files_with_ext(partition_path, INDEX_EXTENSION);
        if log_count == expected_count && index_count == expected_count {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "Expected {expected_count} .log and .index files, found {log_count} .log and {index_count} .index"
        );
        tokio::time::sleep(RETRY_INTERVAL).await;
    }
}

fn count_files_with_ext(dir: &str, ext: &str) -> usize {
    read_dir(dir).map_or(0, |entries| {
        entries
            .filter_map(std::result::Result::ok)
            .filter(|e| e.path().extension().is_some_and(|e| e == ext))
            .count()
    })
}

/// Mirrors the server's deletion rule: a sealed segment is deletable when
/// `seg.end_offset <= min_committed_offset` (see `delete_oldest_segments` in segments.rs).
///
/// `seg_end_offset` is the last offset stored in the segment (inclusive).
/// `committed` is the minimum committed offset across all consumers/groups.
const fn segment_deletable(seg_end_offset: u64, committed: u64) -> bool {
    seg_end_offset <= committed
}
