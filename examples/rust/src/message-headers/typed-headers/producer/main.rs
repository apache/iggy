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

//! Sends messages with typed user headers: strings, integers, floats, booleans
//! and raw bytes. Run `typed-headers-consumer` to read them. `--help` lists the
//! flags.

use anyhow::Result;
use bytes::Bytes;
use iggy::prelude::*;
use iggy_examples::shared::args::Args;
use iggy_examples::shared::system;
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use tokio::time::Instant;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse_with_defaults("typed-headers-producer");
    Registry::default()
        .with(tracing_subscriber::fmt::layer())
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("INFO")))
        .init();
    info!(
        "Typed headers producer has started, selected transport: {}",
        args.transport
    );
    let client_provider_config = Arc::new(ClientProviderConfig::from_args(args.to_sdk_args())?);
    let client = client_provider::get_raw_client(client_provider_config, false).await?;
    let client = IggyClient::new(client);
    client.connect().await?;
    system::init_by_producer(&args, &client).await?;
    produce_messages(&args, &client).await
}

async fn produce_messages(args: &Args, client: &IggyClient) -> Result<(), Box<dyn Error>> {
    let interval = args.get_interval()?;
    info!(
        "Messages will be sent to stream: {}, topic: {}, partition: {} with interval {}.",
        args.stream_id,
        args.topic_id,
        args.partition_id,
        interval.map_or_else(|| "none".to_string(), |i| i.as_human_time_string())
    );
    let stream_id = args.stream_id.clone().try_into()?;
    let topic_id = args.topic_id.clone().try_into()?;
    let mut interval = interval.map(|interval| tokio::time::interval(interval.get_duration()));
    let mut sent_batches = 0;
    let mut message_id: u64 = 0;
    let partitioning = Partitioning::partition_id(args.partition_id);

    loop {
        if args.message_batches_limit > 0 && sent_batches == args.message_batches_limit {
            info!("Sent {sent_batches} batches of messages, exiting.");
            return Ok(());
        }

        if let Some(interval) = &mut interval {
            let _: Instant = interval.tick().await;
        }

        let mut messages = Vec::new();
        for _ in 0..args.messages_per_batch {
            message_id += 1;

            #[expect(
                clippy::cast_precision_loss,
                reason = "message IDs stay far below 2^53, so the float header is exact"
            )]
            let headers = BTreeMap::from([
                (
                    HeaderKey::try_from("event_type")?,
                    HeaderValue::try_from("user_action")?,
                ),
                (1u32.into(), message_id.into()),
                (
                    HeaderKey::try_from("important")?,
                    message_id.is_multiple_of(5).into(),
                ),
                (44u32.into(), (message_id as f64 * 2.0).into()),
                (
                    HeaderKey::try_from("trace_id")?,
                    (i128::from(message_id) * 1_000_000_000_000).into(),
                ),
                (
                    HeaderKey::try_from([0xDE, 0xAD].as_slice())?,
                    HeaderValue::try_from([0xBE, 0xEF, 0xCA, 0xFE].as_slice())?,
                ),
            ]);

            let payload =
                format!(r#"{{"message_id":{message_id},"content":"Hello from typed headers!"}}"#);

            let message = IggyMessage::builder()
                .payload(Bytes::from(payload))
                .user_headers(headers)
                .build()?;
            messages.push(message);
        }

        let _: SendMessagesResponse = client
            .send_messages(&stream_id, &topic_id, &partitioning, &mut messages)
            .await?;
        sent_batches += 1;
        info!(
            "Sent batch {} with {} messages (last message_id: {})",
            sent_batches, args.messages_per_batch, message_id
        );
    }
}
