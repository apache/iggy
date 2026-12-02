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

use crate::server::scenarios::{PARTITION_ID, STREAM_NAME, TOPIC_NAME, cleanup};
use bytes::Bytes;
use iggy::prelude::*;
use integration::harness::{TestHarness, assert_clean_system, login_root};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

// Each replica flushes the committed tail to its segment on its own commit
// walk, and the wait lets that walk run before the restart. On boot the WAL
// replays into the resident journal, so the polls after the restart prove
// the replay and the segment walk at boot, not a read from disk. The disk
// read of an empty payload has a unit test in the partitions crate.
const FLUSH_WAIT: Duration = Duration::from_secs(2);
// The first polls after a restart can land while the cluster still elects.
const RESTART_DEADLINE: Duration = Duration::from_secs(30);
const RESTART_POLL_INTERVAL: Duration = Duration::from_millis(200);

pub async fn run(harness: &mut TestHarness) {
    let client = harness
        .root_client()
        .await
        .expect("Failed to get root client");
    init_system(&client).await;

    let expected: Vec<IggyMessage> = mixed_batch().into_iter().chain(empty_batch()).collect();
    for mut batch in [mixed_batch(), empty_batch()] {
        client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::partition_id(PARTITION_ID),
                &mut batch,
            )
            .await
            .expect("a batch with empty payloads is valid");
    }

    let polled = poll_from_zero(&client, expected.len())
        .await
        .expect("Failed to poll messages with empty payloads");
    assert_same_messages(&polled, &expected);
    drop(client);

    sleep(FLUSH_WAIT).await;
    harness
        .restart_cluster()
        .await
        .expect("Failed to restart the cluster");

    let client = harness
        .new_client()
        .await
        .expect("Failed to connect a new client after the restart");
    timeout(RESTART_DEADLINE, async {
        loop {
            match login_root(&client).await {
                Ok(_) => break,
                Err(IggyError::TransientNotAccepted) => sleep(RESTART_POLL_INTERVAL).await,
                Err(error) => panic!("Root login after restart failed: {error}"),
            }
        }
    })
    .await
    .expect("Root login did not become ready after the restart");
    let polled = poll_from_zero_until(&client, expected.len()).await;
    assert_same_messages(&polled, &expected);

    cleanup(&client, false).await;
    assert_clean_system(&client).await;
}

async fn init_system(client: &IggyClient) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    // One partition, and every message saved to disk as soon as it commits,
    // so the boot after the restart walks segments that hold empty payloads.
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
}

fn mixed_batch() -> Vec<IggyMessage> {
    vec![
        message(1, b"first", None),
        message(2, b"", None),
        message(3, b"", Some(signal_header())),
        message(4, b"last", None),
    ]
}

fn empty_batch() -> Vec<IggyMessage> {
    vec![message(5, b"", None)]
}

fn message(
    id: u128,
    payload: &'static [u8],
    user_headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
) -> IggyMessage {
    IggyMessage::builder()
        .id(id)
        .payload(Bytes::from_static(payload))
        .maybe_user_headers(user_headers)
        .build()
        .expect("Failed to create message")
}

fn signal_header() -> BTreeMap<HeaderKey, HeaderValue> {
    BTreeMap::from([(
        HeaderKey::try_from("signal").unwrap(),
        HeaderValue::try_from("end-of-stream").unwrap(),
    )])
}

async fn poll_from_zero(client: &IggyClient, count: usize) -> Result<PolledMessages, IggyError> {
    client
        .poll_messages(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            PARTITION_ID,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: u32::try_from(count).unwrap(),
                ..PollOptions::default()
            },
        )
        .await
}

async fn poll_from_zero_until(client: &IggyClient, count: usize) -> PolledMessages {
    let deadline = Instant::now() + RESTART_DEADLINE;
    loop {
        match poll_from_zero(client, count).await {
            Ok(polled) if polled.messages.len() >= count => return polled,
            last => {
                assert!(
                    Instant::now() < deadline,
                    "expected {count} messages after the restart, the last poll got {last:?}"
                );
                sleep(RESTART_POLL_INTERVAL).await;
            }
        }
    }
}

fn assert_same_messages(polled: &PolledMessages, expected: &[IggyMessage]) {
    assert_eq!(polled.messages.len(), expected.len());
    for (offset, (actual, expected)) in polled.messages.iter().zip(expected).enumerate() {
        assert_eq!(actual.header.offset, offset as u64);
        assert_eq!(actual.header.id, expected.header.id);
        assert_eq!(actual.header.payload_length, expected.header.payload_length);
        assert_eq!(actual.payload, expected.payload);
        // HTTP returns a message without headers with an empty header list.
        assert_eq!(
            actual.user_headers_map().unwrap().unwrap_or_default(),
            expected.user_headers_map().unwrap().unwrap_or_default(),
            "message {} keeps its user headers",
            expected.header.id
        );
    }
}
