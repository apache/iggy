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

//! Stream and topic setup, and the poll loop of the consumer examples that
//! use the low-level client API.

use crate::shared::args::Args;
use iggy::prelude::*;
use std::error::Error;
use tokio::time::Instant;
use tracing::info;

type MessageHandler = dyn Fn(&IggyMessage) -> Result<(), Box<dyn Error>> + Sync;

/// Waits until the stream and the topic of `args` exist. It checks once per
/// second, so a consumer can start before its producer.
///
/// # Errors
///
/// Returns an error when `--stream-id` or `--topic-id` is not a valid name, or
/// when the topic has fewer partitions than `--partition-id` asks for.
pub async fn init_by_consumer(args: &Args, client: &dyn Client) -> Result<(), Box<dyn Error>> {
    let (stream_id, topic_id, partition_id) = (
        args.stream_id.clone(),
        args.topic_id.clone(),
        args.partition_id,
    );
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    let stream_id = Identifier::named(&stream_id)?;
    let topic_id = Identifier::named(&topic_id)?;
    loop {
        let _: Instant = interval.tick().await;
        info!("Validating if stream: {stream_id} exists..");
        if let Ok(Some(_)) = client.get_stream(&stream_id).await {
            info!("Stream: {stream_id} was found.");
            break;
        }
    }
    loop {
        let _: Instant = interval.tick().await;
        info!("Validating if topic: {} exists..", topic_id);
        let Ok(Some(topic)) = client.get_topic(&stream_id, &topic_id).await else {
            continue;
        };

        info!("Topic: {} was found.", topic_id);
        if topic.partitions_count >= partition_id {
            return Ok(());
        }

        return Err(format!(
            "Topic: {} has only {} partition(s), but partition: {} was requested.",
            topic_id, topic.partitions_count, partition_id
        )
        .into());
    }
}

/// Creates the stream and the topic of `args` when the stream does not exist
/// yet.
///
/// The topic gets `--partitions-count` partitions and
/// `--compression-algorithm`, and its messages never expire.
///
/// # Errors
///
/// Returns an error when `--stream-id` is not a valid name,
/// `--compression-algorithm` is not a known code, or the server refuses a
/// request.
pub async fn init_by_producer(args: &Args, client: &dyn Client) -> Result<(), IggyError> {
    let stream_id = Identifier::named(&args.stream_id)?;
    let topic_name = args.topic_id.clone();
    let stream = client.get_stream(&stream_id).await?;
    if stream.is_some() {
        return Ok(());
    }

    info!("Stream does not exist, creating...");
    let _: StreamDetails = client
        .create_stream(&args.stream_id, &StreamCreateOptions::default())
        .await?;
    let compression_algorithm = CompressionAlgorithm::from_code(args.compression_algorithm)?;
    let _: TopicDetails = client
        .create_topic(
            &stream_id,
            &topic_name,
            &TopicCreateOptions {
                partitions_count: Some(args.partitions_count),
                compression_algorithm: (compression_algorithm != CompressionAlgorithm::default())
                    .then_some(compression_algorithm),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await?;
    Ok(())
}

/// Polls batches from the partition of `args` and passes each message to
/// `handle_message`.
///
/// Each poll reads the next messages, and the server stores the offset on
/// each poll. It stops after `--message-batches-limit` batches that were not
/// empty, or never when the limit is 0.
///
/// # Errors
///
/// Returns an error when an argument is not valid, a poll fails, or
/// `handle_message` returns an error.
pub async fn consume_messages(
    args: &Args,
    client: &dyn Client,
    handle_message: &MessageHandler,
) -> Result<(), Box<dyn Error>> {
    let interval = args.get_interval()?;
    info!(
        "Messages will be polled by consumer: {} from stream: {}, topic: {}, partition: {} with interval {}.",
        args.consumer_id,
        args.stream_id,
        args.topic_id,
        args.partition_id,
        interval.map_or_else(|| "none".to_string(), |i| i.as_human_time_string())
    );

    let stream_id = Identifier::named(&args.stream_id)?;
    let topic_id = Identifier::named(&args.topic_id)?;
    let mut interval = interval.map(|interval| tokio::time::interval(interval.get_duration()));
    let mut consumed_batches = 0;
    let consumer = Consumer {
        kind: ConsumerKind::from_code(args.consumer_kind)?,
        id: Identifier::numeric(args.consumer_id)?,
    };

    loop {
        if args.message_batches_limit > 0 && consumed_batches == args.message_batches_limit {
            info!("Consumed {consumed_batches} batches of messages, exiting.");
            return Ok(());
        }

        if let Some(interval) = &mut interval {
            let _: Instant = interval.tick().await;
        }

        let polled_messages = client
            .poll_messages(
                &stream_id,
                &topic_id,
                args.partition_id,
                &consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: args.messages_per_batch,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await?;
        if polled_messages.messages.is_empty() {
            info!("No messages found.");
            continue;
        }
        consumed_batches += 1;
        for message in polled_messages.messages {
            handle_message(&message)?;
        }
    }
}
