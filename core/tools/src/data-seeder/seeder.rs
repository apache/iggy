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

use iggy::prelude::*;
use rand::RngExt;
use std::collections::BTreeMap;

const PROD_STREAM_NAME: &str = "prod";
const TEST_STREAM_NAME: &str = "test";
const DEV_STREAM_NAME: &str = "dev";

/// Topics of every stream: name and partitions count.
const TOPICS: [(&str, u32); 5] = [
    ("orders", 1),
    ("users", 2),
    ("notifications", 3),
    ("payments", 2),
    ("deliveries", 1),
];

pub async fn seed(client: &IggyClient) -> Result<(), IggyError> {
    let streams = create_streams(client).await?;
    create_topics(client, &streams).await?;
    send_messages(client, &streams).await?;
    Ok(())
}

async fn create_streams(client: &IggyClient) -> Result<Vec<(String, u32)>, IggyError> {
    let mut streams = Vec::new();

    let prod_stream = client
        .create_stream(PROD_STREAM_NAME, &StreamCreateOptions::default())
        .await?;
    streams.push((PROD_STREAM_NAME.to_string(), prod_stream.id));

    let test_stream = client
        .create_stream(TEST_STREAM_NAME, &StreamCreateOptions::default())
        .await?;
    streams.push((TEST_STREAM_NAME.to_string(), test_stream.id));

    let dev_stream = client
        .create_stream(DEV_STREAM_NAME, &StreamCreateOptions::default())
        .await?;
    streams.push((DEV_STREAM_NAME.to_string(), dev_stream.id));

    Ok(streams)
}

async fn create_topics(client: &IggyClient, streams: &[(String, u32)]) -> Result<(), IggyError> {
    for (stream_name, _stream_id) in streams {
        let stream_identifier = Identifier::named(stream_name)?;
        for (topic_name, partitions_count) in TOPICS {
            let _: TopicDetails = client
                .create_topic(
                    &stream_identifier,
                    topic_name,
                    &TopicCreateOptions {
                        partitions_count: Some(partitions_count),
                        message_expiry: Some(IggyExpiry::NeverExpire),
                        ..TopicCreateOptions::default()
                    },
                )
                .await?;
        }
    }
    Ok(())
}

async fn send_messages(client: &IggyClient, streams: &[(String, u32)]) -> Result<(), IggyError> {
    let partitioning = Partitioning::balanced();

    let message_batches_range = 100..=1000;
    let messages_per_batch_range = 10..=100;

    let mut total_messages_sent = 0;
    let mut total_batches_sent = 0;

    for (stream_idx, (stream_name, stream_id)) in streams.iter().enumerate() {
        let stream_id_identifier = Identifier::named(stream_name)?;
        let topics = client.get_topics(&stream_id_identifier).await?;
        tracing::info!(
            "Processing stream {} ({}) ({}/{})",
            stream_name,
            stream_id,
            stream_idx + 1,
            streams.len()
        );

        for (topic_idx, topic) in topics.iter().enumerate() {
            let topic_id_identifier = Identifier::named(&topic.name)?;

            let message_batches = rand::random_range(message_batches_range.clone());
            tracing::info!(
                "Processing topic {} ({}/{}) - {} batches planned",
                topic.name,
                topic_idx + 1,
                topics.len(),
                message_batches
            );

            let mut message_id = 1;

            for batch_idx in 1..=message_batches {
                let messages_count = rand::random_range(messages_per_batch_range.clone());
                let mut messages = Vec::with_capacity(messages_count);

                for include_headers in rand::rng().random_iter::<bool>().take(messages_count) {
                    let payload = format!("{}_data_{}", topic.name, message_id);
                    let headers = if include_headers {
                        Some(BTreeMap::from([
                            (
                                HeaderKey::try_from("key 1")?,
                                HeaderValue::try_from("value1")?,
                            ),
                            (HeaderKey::try_from("key-2")?, true.into()),
                            (HeaderKey::try_from("key_3")?, 123_456_u64.into()),
                        ]))
                    } else {
                        None
                    };

                    let message = if let Some(headers) = headers {
                        IggyMessage::builder()
                            .payload(payload.into())
                            .user_headers(headers)
                            .build()?
                    } else {
                        IggyMessage::builder().payload(payload.into()).build()?
                    };

                    messages.push(message);
                    message_id += 1;
                }

                let _: SendMessagesResponse = client
                    .send_messages(
                        &stream_id_identifier,
                        &topic_id_identifier,
                        &partitioning,
                        &mut messages,
                    )
                    .await?;

                total_messages_sent += messages_count;
                total_batches_sent += 1;

                if batch_idx % 100 == 0 || batch_idx == message_batches {
                    tracing::info!(
                        "Sent {}/{} batches ({} messages total)...",
                        batch_idx,
                        message_batches,
                        total_messages_sent
                    );
                }
            }
        }
    }

    tracing::info!("Total messages sent: {}", total_messages_sent);
    tracing::info!("Total batches sent: {}", total_batches_sent);

    Ok(())
}
