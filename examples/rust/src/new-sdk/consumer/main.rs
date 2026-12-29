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

//! Polls order envelopes with the high-level `IggyConsumer`, as a single
//! consumer or in a consumer group (`--consumer-kind`). Run `new-sdk-producer`
//! to send them. `--help` lists the flags.

use futures_util::StreamExt;
use iggy::prelude::*;
use iggy_examples::shared::args::Args;
use iggy_examples::shared::messages::{
    Envelope, ORDER_CONFIRMED_TYPE, ORDER_CREATED_TYPE, ORDER_REJECTED_TYPE, OrderConfirmed,
    OrderCreated, OrderRejected,
};
use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry};

#[tokio::main]
#[expect(
    clippy::significant_drop_tightening,
    reason = "the consumer must stay alive through shutdown"
)]
async fn main() -> anyhow::Result<(), Box<dyn Error>> {
    let args = Args::parse_with_defaults("new-sdk-consumer");
    Registry::default()
        .with(tracing_subscriber::fmt::layer())
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("INFO")))
        .init();
    info!(
        "New SDK consumer has started, selected transport: {}",
        args.transport
    );
    let client_provider_config = Arc::new(ClientProviderConfig::from_args(args.to_sdk_args())?);
    let client = client_provider::get_raw_client(client_provider_config, false).await?;
    let client = IggyClient::new(client);
    client.connect().await?;

    let name = "new-sdk-consumer";
    let mut consumer = match ConsumerKind::from_code(args.consumer_kind)? {
        ConsumerKind::Consumer => client
            .consumer(name, &args.stream_id, &args.topic_id)?
            .partitions([args.partition_id]),
        ConsumerKind::ConsumerGroup => {
            client.consumer_group(name, &args.stream_id, &args.topic_id)?
        }
        ConsumerKind::ExternalGroup => return Err("an external group cannot poll".into()),
    }
    .create_consumer_group_if_not_exists()
    .polling_strategy(PollingStrategy::next())
    .poll_options(PollOptions {
        count: args.messages_per_batch,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::ONE_SECOND)
    })
    .build();

    consumer.init().await?;
    let result = consume_messages(&args, &client, &mut consumer).await;
    if let Err(error) = consumer.shutdown().await {
        if result.is_ok() {
            return Err(error.into());
        }
        warn!(%error, "Consumer shutdown also failed");
    }
    result
}

async fn consume_messages(
    args: &Args,
    client: &IggyClient,
    consumer: &mut IggyConsumer,
) -> Result<(), Box<dyn Error>> {
    let mut consumed_messages = 0;

    info!(
        "Messages will be polled by consumer: {} from stream: {}, topic: {}, partition: {} with long polling.",
        args.consumer_id, args.stream_id, args.topic_id, args.partition_id
    );

    let total_messages_to_consume = args.message_batches_limit * u64::from(args.messages_per_batch);

    while let Some(message) = consumer.next().await {
        if let Ok(message) = message {
            handle_message(&message)?;
            consumed_messages += 1;

            if args.message_batches_limit > 0 && consumed_messages >= total_messages_to_consume {
                info!(
                    "Consumed {} messages ({} batches of {} messages each), exiting.",
                    consumed_messages, args.message_batches_limit, args.messages_per_batch
                );
                return Ok(());
            }
        } else if let Err(error) = message {
            error!("Error while handling message: {error}");
            resume_partition(client, consumer, error).await?;
        }
    }

    info!(
        "No more messages to consume, consumed {} messages total.",
        consumed_messages
    );
    Ok(())
}

/// The consumer stops a partition after a read with an unknown outcome, a message that does not
/// decode, or a new partition history, and retries any other error by itself. Without a seek, a
/// run on one partition would stall. It also stops a partition after refusals in a row that a
/// retry does not change. A seek would meet the same refusal, so this example ends with it.
async fn resume_partition(
    client: &IggyClient,
    consumer: &mut IggyConsumer,
    error: ReadError,
) -> Result<(), Box<dyn Error>> {
    let Some(partition_id) = error.partition_id else {
        return Ok(());
    };
    // A seek could discard a retained batch or move the position of a new assignment.
    if error.lost.is_some() || error.revoked {
        return Ok(());
    }
    if error.is_lasting_refusal() {
        return Err(error.error.into());
    }
    if let Some(first_missing) = error.first_missing {
        return Err(format!(
            "partition {partition_id} stopped with potentially missing messages starting at offset {first_missing}: {}",
            error.error
        )
        .into());
    }
    let start = match (error.error, error.skip) {
        (IggyError::PartitionLaneBlocked(_, operation), _) => {
            let deadline = Instant::now() + Duration::from_secs(30);
            match client.resolve_operation(operation, deadline).await {
                Ok(()) | Err(IggyError::OperationNotRetained(_)) => {}
                Err(IggyError::FetchProgressUncertain(_) | IggyError::FeatureUnavailable) => {
                    abandon_poll(client, operation).await?;
                }
                Err(resolution_error) => return Err(resolution_error.into()),
            }
            PollingStrategy::next()
        }
        (IggyError::FetchProgressUncertain(operation), _) => {
            abandon_poll(client, operation).await?;
            PollingStrategy::next()
        }
        (_, Some(skip)) => skip,
        (IggyError::HistoryUnavailable, None) => PollingStrategy::next(),
        _ => return Ok(()),
    };
    consumer.seek(partition_id, start).await?;
    Ok(())
}

async fn abandon_poll(client: &IggyClient, operation: u64) -> Result<(), IggyError> {
    match client.abandon_operation(operation).await {
        Ok(()) | Err(IggyError::OperationNotRetained(_)) => Ok(()),
        Err(error) => Err(error),
    }
}

fn handle_message(message: &ReceivedMessage) -> anyhow::Result<(), Box<dyn Error>> {
    // The payload can be of any type as it is a raw byte array. In this case it's a JSON string.
    let json = std::str::from_utf8(&message.message.payload)?;
    // The message envelope can be used to send the different types of messages to the same topic.
    let envelope = serde_json::from_str::<Envelope>(json)?;
    info!(
        "Handling message type: {} at offset: {} in partition ID: {} with current offset: {}",
        envelope.message_type,
        message.message.header.offset,
        message.partition_id,
        message.current_offset,
    );
    match envelope.message_type.as_str() {
        ORDER_CREATED_TYPE => {
            let order_created = serde_json::from_str::<OrderCreated>(&envelope.payload)?;
            info!("{:#?}", order_created);
        }
        ORDER_CONFIRMED_TYPE => {
            let order_confirmed = serde_json::from_str::<OrderConfirmed>(&envelope.payload)?;
            info!("{:#?}", order_confirmed);
        }
        ORDER_REJECTED_TYPE => {
            let order_rejected = serde_json::from_str::<OrderRejected>(&envelope.payload)?;
            info!("{:#?}", order_rejected);
        }
        _ => {
            warn!("Received unknown message type: {}", envelope.message_type);
        }
    }
    Ok(())
}
