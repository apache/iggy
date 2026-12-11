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

use std::collections::HashMap;
use std::time::Duration;

use futures::future::join_all;
use iggy::prelude::*;
use integration::harness::{GeoClusterPair, GeoSide};
use tokio::time::{Instant, sleep};

use super::geo_link_flow_fs::{
    clients, create_and_follow, geo_link_options, link_pair, payload_text, send, started,
    text_message, wait_until_served,
};

const ONE_WAY: Duration = Duration::from_millis(40);
/// Enough senders of one message at a time for about 1,000 messages a
/// second, so that one answer holds more batches than the shadow
/// partition's pipeline takes at once.
const SENDERS: usize = 40;
const SEND_INTERVAL: Duration = Duration::from_millis(4);
const WARM_UP: u64 = 20;
const PER_SENDER: u64 = 400;
const OBSERVE_INTERVAL: Duration = Duration::from_millis(1);
const OBSERVE_DEADLINE: Duration = Duration::from_secs(120);

/// Prints how long a committed message takes to show on the shadow across
/// a link of a [`ONE_WAY`] delay each way, with one read in flight and with
/// four. It measures and checks only the order, so it runs by hand:
/// `cargo test -p integration -- --ignored geo_link_latency --nocapture`.
#[tokio::test]
#[ignore = "measures the visibility latency of the link; run by hand"]
async fn given_a_delayed_link_under_steady_sends_when_reads_are_pipelined_should_show_messages_sooner()
 {
    for depth in [1, 4] {
        let (mut latencies, sent_in) = visibility_latencies(depth).await;
        latencies.sort_unstable();
        let percentile = |share: usize| latencies[(latencies.len() - 1) * share / 100];
        println!(
            "reads in flight {depth}, round trip {:?}, {} messages in {sent_in:?}: p50 {:?} \
             p90 {:?} p99 {:?} max {:?}",
            2 * ONE_WAY,
            latencies.len(),
            percentile(50),
            percentile(90),
            percentile(99),
            percentile(100),
        );
    }
}

/// The time from each send's reply on the origin to the shadow serving its
/// message, with `depth` link reads in flight, and how long the sends took.
async fn visibility_latencies(depth: u32) -> (Vec<Duration>, Duration) {
    let pair = started(
        link_pair()
            .test_name(format!("geo_link_latency_{depth}"))
            .extra_env("IGGY_GEO_LINK_READS_IN_FLIGHT", depth.to_string()),
    )
    .await;
    let linked = create_and_follow(&pair, GeoSide::A, &geo_link_options(1)).await;
    let (client_a, client_b) = clients(&pair).await;
    for index in 0..WARM_UP {
        send(
            &client_a,
            linked.own(),
            0,
            vec![text_message(format!("warm-{index}"))],
        )
        .await;
    }
    wait_until_served(&client_b, linked.shadow(), 0, WARM_UP - 1).await;
    pair.b()
        .link_relay()
        .expect("a link to dc-a")
        .delay(ONE_WAY);
    sleep(4 * ONE_WAY).await;

    let senders = senders(&pair).await;
    let started_at = Instant::now();
    let sends = join_all(senders.iter().enumerate().map(|(sender, client)| {
        let topic = linked.own();
        async move {
            let mut acked = Vec::with_capacity(usize::try_from(PER_SENDER).unwrap_or_default());
            for index in 0..PER_SENDER {
                let text = format!("timed-{sender}-{index}");
                send(client, topic.clone(), 0, vec![text_message(text.clone())]).await;
                acked.push((text, Instant::now()));
                sleep(SEND_INTERVAL).await;
            }
            acked
        }
    }));
    let end = WARM_UP + PER_SENDER * SENDERS as u64;
    let (acked, seen) = tokio::join!(sends, observe(&client_b, linked.shadow(), end));
    let sent_in = started_at.elapsed();
    let latencies = acked
        .into_iter()
        .flatten()
        .map(|(text, acked)| seen[&text].saturating_duration_since(acked))
        .collect();
    (latencies, sent_in)
}

async fn senders(pair: &GeoClusterPair) -> Vec<IggyClient> {
    let mut senders = Vec::with_capacity(SENDERS);
    for _ in 0..SENDERS {
        senders.push(pair.a().root_client().await.expect("a client of dc-a"));
    }
    senders
}

/// When the shadow first serves each measured message, by payload, polled
/// in order up to `end` so that a gap or a reorder stops the poll.
async fn observe(
    client: &IggyClient,
    (stream, topic): (Identifier, Identifier),
    end: u64,
) -> HashMap<String, Instant> {
    let deadline = Instant::now() + OBSERVE_DEADLINE;
    let mut seen = HashMap::new();
    let mut next = WARM_UP;
    while next < end {
        assert!(
            Instant::now() < deadline,
            "the shadow served offsets up to {next} of {end}"
        );
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(next),
                PollOptions {
                    count: 1000,
                    ..PollOptions::default()
                },
            )
            .await
            .map(|polled| polled.messages)
            .unwrap_or_default();
        let now = Instant::now();
        for message in polled {
            assert_eq!(message.header.offset, next, "the shadow serves in order");
            seen.insert(payload_text(&message), now);
            next += 1;
        }
        sleep(OBSERVE_INTERVAL).await;
    }
    seen
}
