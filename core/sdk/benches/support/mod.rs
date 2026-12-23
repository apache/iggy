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

//! What the producer benchmarks share.

pub mod stub_server;

use bytes::Bytes;
use iggy::clients::producer_error_callback::{ErrorCallback, ErrorCtx};
use iggy::prelude::{DirectConfig, IggyClient, IggyMessage, Partitioning, SendMessagesResponse};
use std::env;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use stub_server::{STREAM, StubServer, TOPIC};
use tokio::time::timeout;

const PAYLOAD: &[u8] = &[42; 256];
/// The client reconnects without a limit, so it never gives up a server that is gone.
const SETUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Counts the writes that the producer gave up, and prints why: one that never reaches the server
/// otherwise ends as a timeout.
#[derive(Debug, Clone, Default)]
pub struct Failures(Arc<AtomicUsize>);

impl Failures {
    pub fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl ErrorCallback for Failures {
    fn call(&self, ctx: ErrorCtx) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        eprintln!("the producer gave up a write: {}", ctx.cause);
        let _: usize = self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(ready(()))
    }
}

/// The number of sends from the first argument, or `default` if that is not a number: Cargo also
/// passes `--bench`, and name filters that are for other targets.
pub fn sends_argument(default: usize, multiple: usize) -> usize {
    let sends = env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default);
    assert!(
        sends > 0 && sends.is_multiple_of(multiple),
        "the number of sends must be a positive multiple of {multiple}"
    );
    sends
}

/// A client that signed in and knows the route of each partition.
#[expect(clippy::expect_used, reason = "a setup that hangs fails the run")]
pub async fn connect(server: &StubServer, partitions: u32) -> IggyClient {
    timeout(SETUP_TIMEOUT, async {
        let client = server.connect().await;
        cache_routes(server, &client, partitions).await;
        client
    })
    .await
    .expect("the server answers in time")
}

/// Sends one message to each partition, after which the client knows the route of each.
#[expect(clippy::expect_used, reason = "the server accepts every write")]
async fn cache_routes(server: &StubServer, client: &IggyClient, partitions: u32) {
    let producer = client
        .producer(STREAM, TOPIC)
        .expect("valid names")
        .direct(DirectConfig::builder().build())
        .build();
    producer.init().await.expect("the topic exists");
    server.expect(u64::from(partitions), false);
    for partition_id in 0..partitions {
        let _: SendMessagesResponse = producer
            .send_with_partitioning(
                vec![message(0)],
                Some(Arc::new(Partitioning::partition_id(partition_id))),
            )
            .await
            .expect("a write");
    }
    drop(producer);
    server.complete().await;
}

#[expect(clippy::expect_used, reason = "the payload is small")]
pub fn message(id: u128) -> IggyMessage {
    IggyMessage::builder()
        .id(id)
        .payload(Bytes::from_static(PAYLOAD))
        .build()
        .expect("a valid message")
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a printed mean: the number of sends stays far below 2^52"
)]
pub fn nanos_per_send(elapsed: Duration, sends: usize) -> f64 {
    elapsed.as_secs_f64() * 1e9 / sends as f64
}

pub fn quartiles(values: impl Iterator<Item = f64>) -> [f64; 3] {
    let mut sorted: Vec<f64> = values.collect();
    sorted.sort_unstable_by(f64::total_cmp);
    [1, 2, 3].map(|quarter| {
        let upper = quarter * sorted.len() / 4;
        sorted[upper.saturating_sub(1)].midpoint(sorted[upper])
    })
}
