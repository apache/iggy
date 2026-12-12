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

//! A crash restart after `delete_segments` removed the segment that the WAL checkpoint cursor
//! ends must serve the data written past it.

use bytes::Bytes;
use iggy::prelude::*;
use integration::harness::{TestBinary, TestBinaryError, TestHarness, disk};
use integration::iggy_harness;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const STREAM_NAME: &str = "delete-segments-crash-stream";
const TOPIC_NAME: &str = "delete-segments-crash-topic";
const PARTITION_ID: u32 = 0;
/// The smallest segment a topic may declare.
const SEGMENT_SIZE: u64 = 1024 * 1024;
const SEALING_PAYLOAD_SIZE: usize = 26_000;
/// A single message batch takes 26,304 bytes of the segment with its headers, so forty messages
/// fill a [`SEGMENT_SIZE`] segment and thirty nine do not. The fortieth seals the segment and
/// the next offset starts the following one.
const SEALING_MESSAGES: u64 = 40;
/// Batch 1 (100 messages, offsets 40..140) exceeds both the initial 65-offset lease
/// and a single background extension to 129, so it always settles at reservation 204
/// with 64 offsets of headroom. Batch 2 (70 messages, offsets 140..210) then triggers
/// one inline claim that records `offset_frontier = 140` and ends with 64 offsets of
/// headroom, so no background extension can advance the frontier before the kill.
const FIRST_LATER_BATCH_SIZE: u64 = 100;
const SECOND_LATER_BATCH_SIZE: u64 = 70;
const FOLLOW_UP_BATCH_SIZE: u64 = 10;
const DELETE_TIMEOUT: Duration = Duration::from_secs(30);
const SETUP_TIMEOUT: Duration = Duration::from_secs(120);
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(60);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// With no traffic after the sealing message, the checkpoint that the delete requests lands
/// exactly at the end of the sealed segment, and the delete then removes that segment. The
/// batches sent after it claim reservations that record a superblock frontier above that cursor.
/// A boot must plant the emptied chain at the cursor, not at the frontier.
#[iggy_harness(
    cluster_nodes = 1,
    server(
        partition.offset_reservation_lease = "64",
        partition.checkpoint_idle_delay = "5 min",
        partition.checkpoint_max_delay = "10 min"
    )
)]
async fn given_a_deleted_segment_ending_at_the_checkpoint_when_the_server_crashes_should_serve_the_later_messages(
    harness: &mut TestHarness,
) {
    let stream = Identifier::named(STREAM_NAME).expect("stream identifier");
    let topic = Identifier::named(TOPIC_NAME).expect("topic identifier");

    setup_deleted_segment_and_kill(harness, &stream, &topic).await;
    let last_offset = SEALING_MESSAGES + FIRST_LATER_BATCH_SIZE + SECOND_LATER_BATCH_SIZE - 1;
    assert_crash_preconditions(harness, last_offset);

    harness.restart_node(0).expect("restart the server");

    let messages = wait_for_messages(harness, &stream, &topic, last_offset)
        .await
        .expect("the restarted server should serve every message past the deleted segment");
    let expected = (SEALING_MESSAGES..=last_offset)
        .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
        .collect::<Vec<_>>();
    assert_eq!(
        messages, expected,
        "the restart must serve exactly the messages past the deleted segment"
    );
}

/// If a prior boot planted empty segment files at the recorded frontier inside the WAL tail,
/// recovery must remove those stray empty files so a subsequent checkpoint and restart succeed.
#[iggy_harness(
    cluster_nodes = 1,
    server(
        partition.offset_reservation_lease = "64",
        partition.checkpoint_idle_delay = "5 min",
        partition.checkpoint_max_delay = "10 min"
    )
)]
async fn given_stray_empty_segment_at_frontier_inside_wal_tail_when_restarted_and_checkpointed_should_serve_all_messages(
    harness: &mut TestHarness,
) {
    let stream = Identifier::named(STREAM_NAME).expect("stream identifier");
    let topic = Identifier::named(TOPIC_NAME).expect("topic identifier");

    let partition_dir = setup_deleted_segment_and_kill(harness, &stream, &topic).await;
    let last_offset = SEALING_MESSAGES + FIRST_LATER_BATCH_SIZE + SECOND_LATER_BATCH_SIZE - 1;
    let frontier = assert_crash_preconditions(harness, last_offset);

    let stray_log = partition_dir.join(format!("{frontier:020}.log"));
    let stray_index = partition_dir.join(format!("{frontier:020}.index"));
    std::fs::write(&stray_log, []).expect("plant empty stray log at frontier");
    std::fs::write(&stray_index, []).expect("plant empty stray index at frontier");

    harness.restart_node(0).expect("restart the server");

    let messages = wait_for_messages(harness, &stream, &topic, last_offset)
        .await
        .expect("the restarted server should serve every message past the deleted segment");
    let expected = (SEALING_MESSAGES..=last_offset)
        .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
        .collect::<Vec<_>>();
    assert_eq!(
        messages, expected,
        "the restart must serve exactly the messages past the deleted segment"
    );
    assert!(
        !stray_log.exists(),
        "recovery must remove stray empty log at {frontier}"
    );
    assert!(
        !stray_index.exists(),
        "recovery must remove stray empty index at {frontier}"
    );

    let client = timeout(SEND_TIMEOUT, harness.tcp_root_client())
        .await
        .expect("connect to restarted server before timeout")
        .expect("TCP root client after restart");
    let follow_up_start = last_offset + 1;
    let follow_up_end = follow_up_start + FOLLOW_UP_BATCH_SIZE - 1;
    let batch = (follow_up_start..=follow_up_end)
        .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
        .collect();
    timeout(SEND_TIMEOUT, send_batch(&client, &stream, &topic, batch))
        .await
        .expect("send follow-up batch before timeout");
    drop(client);

    harness
        .stop_node(0)
        .expect("gracefully stop the server to advance the WAL checkpoint");
    let stop = harness
        .node(0)
        .last_stop()
        .expect("graceful stop should record stop details");
    assert!(
        !stop.killed_after_timeout
            && stop.wait_error.is_none()
            && stop.exit_status.is_some_and(|status| status.success()),
        "graceful stop must exit cleanly without timeout or error: {stop:?}"
    );
    let checkpoint_after_stop = disk::read_partition_wal_checkpoint(&harness.node(0).data_path())
        .expect("WAL checkpoint should exist after graceful stop");
    assert!(
        checkpoint_after_stop > frontier,
        "expected WAL checkpoint ({checkpoint_after_stop}) to advance past planted frontier ({frontier})"
    );

    harness
        .start_node(0)
        .expect("start the server after checkpoint");

    let messages = wait_for_messages(harness, &stream, &topic, follow_up_end)
        .await
        .expect("the server should serve all messages after checkpoint and restart");
    let expected = (SEALING_MESSAGES..=follow_up_end)
        .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
        .collect::<Vec<_>>();
    assert_eq!(
        messages, expected,
        "the second restart must serve every message past the deleted segment"
    );
}

async fn setup_deleted_segment_and_kill(
    harness: &mut TestHarness,
    stream: &Identifier,
    topic: &Identifier,
) -> std::path::PathBuf {
    let partition_dir = timeout(SETUP_TIMEOUT, async {
        let client = harness.tcp_root_client().await.expect("TCP root client");
        let stream_details = client
            .create_stream(STREAM_NAME, &StreamCreateOptions::default())
            .await
            .expect("create stream");
        let topic_details = client
            .create_topic(
                stream,
                TOPIC_NAME,
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    segment_size: Some(IggyByteSize::from(SEGMENT_SIZE)),
                    durability: Durability::Persisted,
                    ..TopicCreateOptions::default()
                },
            )
            .await
            .expect("create topic");
        let partition_dir = harness.node(0).data_path().join(format!(
            "streams/{}/topics/{}/partitions/{PARTITION_ID}",
            stream_details.id, topic_details.id
        ));
        let first_segment = partition_dir.join(format!("{:020}.log", 0));

        for offset in 0..SEALING_MESSAGES {
            let payload = Bytes::from(vec![b'x'; SEALING_PAYLOAD_SIZE]);
            send_batch(&client, stream, topic, vec![(offset, payload)]).await;
        }
        client
            .delete_segments(stream, topic, PARTITION_ID, 1)
            .await
            .expect("delete the sealed segment");
        wait_until_removed(&first_segment).await;

        let first_later_end = SEALING_MESSAGES + FIRST_LATER_BATCH_SIZE;
        let first_later = (SEALING_MESSAGES..first_later_end)
            .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
            .collect();
        send_batch(&client, stream, topic, first_later).await;

        let second_later_end = first_later_end + SECOND_LATER_BATCH_SIZE;
        let second_later = (first_later_end..second_later_end)
            .map(|offset| (offset, Bytes::from(format!("message-{offset}"))))
            .collect();
        send_batch(&client, stream, topic, second_later).await;
        drop(client);
        partition_dir
    })
    .await
    .expect("delete-segments test setup timed out");

    harness.kill_node(0).expect("kill the server");
    partition_dir
}

fn assert_crash_preconditions(harness: &TestHarness, last_offset: u64) -> u64 {
    assert_eq!(
        disk::read_partition_wal_checkpoint(&harness.node(0).data_path()),
        Some(SEALING_MESSAGES),
        "the WAL checkpoint must sit at the deleted segment boundary before restart"
    );
    let frontier = disk::read_partition_superblock_state(&harness.node(0).data_path())
        .expect("partition superblock should be written after reservation claim")
        .offset_frontier;
    assert!(
        frontier > SEALING_MESSAGES && frontier <= last_offset,
        "expected superblock offset_frontier in ({SEALING_MESSAGES}, {last_offset}], got {frontier}"
    );
    frontier
}

async fn send_batch(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    batch: Vec<(u64, Bytes)>,
) {
    let mut messages = batch
        .into_iter()
        .map(|(offset, payload)| {
            IggyMessage::builder()
                .id(u128::from(offset))
                .payload(payload)
                .build()
                .expect("build message")
        })
        .collect::<Vec<_>>();
    client
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .expect("send messages");
}

async fn wait_until_removed(path: &std::path::Path) {
    let deadline = Instant::now() + DELETE_TIMEOUT;
    while path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} was not removed within {DELETE_TIMEOUT:?}",
            path.display()
        );
        sleep(RETRY_INTERVAL).await;
    }
}

/// Retries polling from the first offset past the deleted segment until the response
/// ends at `last_offset`.
async fn wait_for_messages(
    harness: &TestHarness,
    stream: &Identifier,
    topic: &Identifier,
    last_offset: u64,
) -> Result<Vec<(u64, Bytes)>, TestBinaryError> {
    let consumer = Consumer::new(Identifier::numeric(1).expect("consumer identifier"));
    let count = u32::try_from(last_offset - SEALING_MESSAGES + 1).expect("a small message count");
    let deadline = Instant::now() + RECOVERY_TIMEOUT;
    let mut last_error = None;
    loop {
        if !harness.node(0).is_running() {
            return Err(TestBinaryError::InvalidState {
                message: format!(
                    "the server exited while waiting for offset {last_offset} (last error: {last_error:?})"
                ),
            });
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(TestBinaryError::InvalidState {
                message: format!(
                    "the partition did not serve offset {last_offset} within {RECOVERY_TIMEOUT:?} (last error: {last_error:?})"
                ),
            });
        }
        let attempt_timeout = ATTEMPT_TIMEOUT.min(remaining);
        let attempt = timeout(attempt_timeout, async {
            let client = harness
                .tcp_root_client()
                .await
                .map_err(|err| format!("connect: {err:?}"))?;
            let polled = client
                .poll_messages(
                    stream,
                    topic,
                    PARTITION_ID,
                    &consumer,
                    &PollingStrategy::offset(SEALING_MESSAGES),
                    PollOptions {
                        count,
                        ..PollOptions::default()
                    },
                )
                .await
                .map_err(|err| format!("poll: {err:?}"))?;
            Ok::<_, String>(
                polled
                    .messages
                    .iter()
                    .map(|message| (message.header.offset, message.payload.clone()))
                    .collect::<Vec<_>>(),
            )
        })
        .await;
        match attempt {
            Ok(Ok(messages)) if messages.last().map(|(offset, _)| *offset) == Some(last_offset) => {
                return Ok(messages);
            }
            Ok(Ok(messages)) => {
                last_error = Some(format!(
                    "polled {} messages, last={:?}",
                    messages.len(),
                    messages.last().map(|(offset, _)| *offset)
                ));
            }
            Ok(Err(err)) => last_error = Some(err),
            Err(_) => last_error = Some(format!("attempt timed out after {attempt_timeout:?}")),
        }
        if Instant::now() >= deadline {
            return Err(TestBinaryError::InvalidState {
                message: format!(
                    "the partition did not serve offset {last_offset} within {RECOVERY_TIMEOUT:?} (last error: {last_error:?})"
                ),
            });
        }
        sleep(RETRY_INTERVAL).await;
    }
}
