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

//! Two clusters on `fs`, `dc-a` and `dc-b`. A `geo_link` topic of `dc-a`
//! becomes a linked shadow topic in `dc-b`: a log of its own that only the
//! link appends to.

use iggy::prelude::*;
use integration::harness::{GeoClusterPair, GeoSide};

const STREAM: &str = "orders";
const TOPIC: &str = "payments";
const PARTITIONS: u32 = 2;

#[tokio::test]
async fn given_a_geo_link_topic_when_the_peer_adopts_it_should_keep_a_linked_shadow_that_refuses_sends_and_survives_a_restart()
 {
    let mut pair = GeoClusterPair::builder()
        .geo_mode(GeoMode::GeoLink)
        .build()
        .expect("the pair");
    pair.start().await.expect("both clusters boot");
    let topic_id = {
        let client_a = pair.a().root_client().await.expect("a client of dc-a");
        client_a
            .create_stream(STREAM, &StreamCreateOptions::default())
            .await
            .expect("create the stream");
        let topic = pair
            .a()
            .create_geo_topic(&client_a, &named(STREAM), TOPIC, PARTITIONS)
            .await
            .expect("dc-a takes the geo_link topic");
        assert_eq!(
            topic.resolved_options().geo_mode,
            Some(GeoMode::GeoLink),
            "the topic of dc-a"
        );
        client_a
            .send_messages(
                &named(STREAM),
                &named(TOPIC),
                &Partitioning::partition_id(0),
                &mut [message("written in dc-a")],
            )
            .await
            .expect("dc-a takes a send to its geo_link topic");
        topic.id
    };

    assert_linked_shadow(&pair, topic_id).await;

    let b = pair.cluster_mut(GeoSide::B);
    b.stop().await.expect("dc-b stops");
    b.start().await.expect("dc-b returns");

    assert_linked_shadow(&pair, topic_id).await;
}

/// `dc-b` serves the topic `topic_id` of `dc-a` as a shadow topic that keeps
/// a log of its own, refuses a client's send to each partition and answers
/// a poll from that log.
async fn assert_linked_shadow(pair: &GeoClusterPair, topic_id: u32) {
    let cluster = pair.b();
    let client = cluster.root_client().await.expect("a client of dc-b");
    let shadow = cluster
        .wait_for_shadow_topic(&client, STREAM, topic_id)
        .await
        .expect("dc-b adopts the geo_link topic of dc-a");
    let stream = numeric(shadow.id);
    let topic = numeric(topic_id);
    let details = client
        .get_topic(&stream, &topic)
        .await
        .expect("get the shadow topic")
        .expect("the shadow topic exists");
    let partition_ids: Vec<u32> = details
        .partitions
        .iter()
        .map(|partition| partition.id)
        .collect();
    assert_eq!(partition_ids, [0, 1], "the partitions of dc-a");
    let resolved = details.resolved_options();
    assert_eq!(resolved.geo_mode, Some(GeoMode::GeoLink));
    assert!(resolved.tiered_storage, "a linked shadow tiers its own log");

    for partition in 0..PARTITIONS {
        let refused = client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut [message("written in dc-b")],
            )
            .await;
        assert_eq!(
            refused.map_err(|error| error.as_code()),
            Err(IggyError::ShadowStreamReadOnly.as_code()),
            "a send to partition {partition} of the shadow"
        );
        // Nothing in this test pulls from dc-a, so the shadow's own log is
        // empty, where a shadow that reads the peer's store would serve the
        // peer's messages.
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                partition,
                &Consumer::new(named("reader")),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: 10,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("a poll of partition {partition}: {error}"));
        assert!(
            polled.messages.is_empty(),
            "partition {partition} of the shadow"
        );
    }
}

fn message(payload: &'static str) -> IggyMessage {
    IggyMessage::builder()
        .payload(payload.into())
        .build()
        .expect("a message")
}

fn named(name: &str) -> Identifier {
    Identifier::named(name).expect("a valid identifier")
}

fn numeric(id: u32) -> Identifier {
    Identifier::numeric(id).expect("a valid identifier")
}
