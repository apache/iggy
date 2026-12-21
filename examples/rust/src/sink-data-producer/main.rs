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

//! Sends 100 batches of 100 to 499 random user records as JSON, for example as
//! input of a connector sink. The environment variables `IGGY_ADDRESS`,
//! `IGGY_USERNAME`, `IGGY_PASSWORD`, `IGGY_STREAM` and `IGGY_TOPIC` set the server
//! and the target.

use chrono::{DateTime, Days, Utc};
use iggy::prelude::{
    Client, DirectConfig, IggyClient, IggyClientBuilder, IggyDuration, IggyError, IggyMessage,
    Partitioning, SendMessagesResponse,
};
use rand::{RngExt, distr::Alphanumeric};
use serde::{Deserialize, Serialize};
use std::{env, str::FromStr, time::Duration};
use thiserror::Error;
use tracing::info;
use tracing_subscriber::{EnvFilter, Registry, layer::SubscriberExt, util::SubscriberInitExt};

const SOURCES: [&str; 6] = ["browser", "mobile", "desktop", "email", "network", "other"];
const STATES: [&str; 5] = ["active", "inactive", "blocked", "deleted", "unknown"];
const DOMAINS: [&str; 5] = [
    "gmail.com",
    "yahoo.com",
    "hotmail.com",
    "outlook.com",
    "aol.com",
];

#[tokio::main]
#[expect(
    clippy::significant_drop_tightening,
    reason = "`producer` sends in the loop that runs up to the final log lines of `main`"
)]
async fn main() -> Result<(), DataProducerError> {
    Registry::default()
        .with(tracing_subscriber::fmt::layer())
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("INFO")))
        .init();
    info!("Starting data producer...");
    let address = env::var("IGGY_ADDRESS").unwrap_or_else(|_| "localhost:8090".to_owned());
    let username = env::var("IGGY_USERNAME").unwrap_or_else(|_| "iggy".to_owned());
    let password = env::var("IGGY_PASSWORD").unwrap_or_else(|_| "iggy".to_owned());
    let stream = env::var("IGGY_STREAM").unwrap_or_else(|_| "qw".to_owned());
    let topic = env::var("IGGY_TOPIC").unwrap_or_else(|_| "records".to_owned());
    let client = create_client(&address, &username, &password).await?;
    let producer = client
        .producer(&stream, &topic)?
        .direct(
            DirectConfig::builder()
                .batch_length(1000)
                .linger_time(IggyDuration::new(Duration::from_millis(5)))
                .build(),
        )
        .partitioning(Partitioning::balanced())
        .build();
    producer.init().await?;

    let mut rng = rand::rng();
    let mut batches_count = 0;
    let mut total_msg = 0;
    while batches_count < 100 {
        let records_count = rng.random_range(100u32..500);
        let messages = (0..records_count)
            .map(|_| random_record())
            .filter_map(|record| serde_json::to_string(&record).ok())
            .filter_map(|payload| IggyMessage::from_str(&payload).ok())
            .collect::<Vec<_>>();
        let _: SendMessagesResponse = producer.send(messages).await?;
        info!("Sent {records_count} messages");
        total_msg += records_count;
        batches_count += 1;
    }

    info!("Reached maximum batches count");
    info!("Produced {total_msg} messages.");
    Ok(())
}

async fn create_client(
    address: &str,
    username: &str,
    password: &str,
) -> Result<IggyClient, IggyError> {
    let connection_string = format!("iggy://{username}:{password}@{address}");
    let client = IggyClientBuilder::from_connection_string(&connection_string)?.build()?;
    client.connect().await?;
    Ok(client)
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    user_id: String,
    user_type: u8,
    email: String,
    source: String,
    state: String,
    created_at: DateTime<Utc>,
    message: String,
}

fn random_record() -> Record {
    let mut rng = rand::rng();
    let source = SOURCES[rng.random_range(0..SOURCES.len())].to_owned();
    let state = STATES[rng.random_range(0..STATES.len())].to_owned();
    let email = format!(
        "{}@{}",
        random_string(rng.random_range(3..20)),
        DOMAINS[rng.random_range(0..DOMAINS.len())]
    );
    let created_at = Utc::now() - Days::new(rng.random_range(0..1000));
    Record {
        user_id: format!("user_{}", rng.random_range(1u32..100)),
        user_type: rng.random_range(1u8..5),
        email,
        source,
        state,
        message: random_string(rng.random_range(10..100)),
        created_at,
    }
}

fn random_string(size: usize) -> String {
    let mut rng = rand::rng();
    let text: String = (0..size)
        .map(|_| char::from(rng.sample(Alphanumeric)))
        .collect();
    text
}

#[derive(Debug, Error)]
enum DataProducerError {
    #[error("Iggy client error")]
    IggyClient(#[from] iggy::prelude::ClientError),
    #[error("Iggy error")]
    IggyError(#[from] iggy::prelude::IggyError),
}
