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

use futures::StreamExt;
use iggy::prelude::*;
use iggy::stream_builder::{IggyConsumerConfig, IggyStreamConsumer};
use integration::harness::TestHarness;
use integration::iggy_harness;
use std::str::FromStr;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const STREAM_NAME: &str = "123";
/// The HTTP server reads a path segment made of digits as a numeric ID, so it cannot find
/// `STREAM_NAME` by its name.
const HTTP_STREAM_NAME: &str = "stream-builder-http";
const TOKEN_NAME: &str = "stream-builder-token";
const TOPIC_NAME: &str = "stream-builder-topic";
const CONSUMER_NAME: &str = "stream-builder-consumer";
const PAYLOAD: &str = "sent over http";
const BATCH_LENGTH: u32 = 1;
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Generous, so that a loaded machine still creates the stream within the retries.
const INIT_RETRIES: u32 = 10;
const STREAM_CREATION_DELAY: Duration = Duration::from_secs(2);

#[iggy_harness]
async fn given_consumer_config_when_building_twice_should_reuse_the_named_stream_and_topic(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.expect("Root client");
    let config = consumer_config(STREAM_NAME, ConsumerKind::Consumer, true);
    let stream_id = Identifier::named(STREAM_NAME).unwrap();

    for build in 1..=2 {
        let mut consumer = IggyStreamConsumer::build(&client, &config)
            .await
            .unwrap_or_else(|err| {
                panic!("Stream consumer should initialize on build {build}: {err}")
            });

        let streams = client.get_streams().await.expect("Read streams");
        let stream_names: Vec<&str> = streams.iter().map(|stream| stream.name.as_str()).collect();
        assert_eq!(stream_names, vec![STREAM_NAME]);

        let topics = client.get_topics(&stream_id).await.expect("Read topics");
        let topic_names: Vec<&str> = topics.iter().map(|topic| topic.name.as_str()).collect();
        assert_eq!(topic_names, vec![TOPIC_NAME]);

        consumer.shutdown().await.expect("Shut down consumer");
    }
}

#[iggy_harness]
async fn given_an_http_url_when_building_from_it_should_sign_in_and_read_what_was_sent(
    harness: &TestHarness,
) {
    let url = http_url(harness);
    let producer_config = IggyProducerConfig::from_stream_topic(
        HTTP_STREAM_NAME,
        TOPIC_NAME,
        BATCH_LENGTH,
        IggyDuration::ONE_SECOND,
    )
    .expect("Producer config");

    let (producer_client, producer) =
        IggyStreamProducer::with_client_from_url(&url, &producer_config)
            .await
            .expect("An HTTP producer signs in with the credentials of its URL");
    producer
        .send_one(IggyMessage::from_str(PAYLOAD).expect("Message"))
        .await
        .expect("Send over HTTP");
    let (consumer_client, mut consumer) = IggyStreamConsumer::with_client_from_url(
        &url,
        &consumer_config(HTTP_STREAM_NAME, ConsumerKind::Consumer, true),
    )
    .await
    .expect("An HTTP consumer signs in with the credentials of its URL");
    let received = timeout(READ_TIMEOUT, consumer.next())
        .await
        .expect("The consumer reads within the timeout")
        .expect("The consumer stream is open")
        .expect("Read over HTTP");

    assert_eq!(received.message.payload, PAYLOAD.as_bytes());
    consumer.shutdown().await.expect("Shut down consumer");
    producer.shutdown().await;
    consumer_client
        .shutdown()
        .await
        .expect("Shut down consumer client");
    producer_client
        .shutdown()
        .await
        .expect("Shut down producer client");
}

#[iggy_harness]
async fn given_an_http_url_when_building_a_group_consumer_should_refuse_the_group(
    harness: &TestHarness,
) {
    let built = IggyStreamConsumer::with_client_from_url(
        &http_url(harness),
        &consumer_config(HTTP_STREAM_NAME, ConsumerKind::ConsumerGroup, true),
    )
    .await;

    assert!(
        matches!(built, Err(IggyError::FeatureUnavailable)),
        "HTTP cannot join a consumer group: {:?}",
        built.map(|_| ())
    );
    let root = harness.root_client().await.expect("Root client");
    let topic = root
        .get_topic(
            &Identifier::named(HTTP_STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
        )
        .await
        .expect("Read topic");
    assert!(
        topic.is_some(),
        "the build creates the stream and the topic before the consumer refuses the group"
    );
}

#[iggy_harness]
async fn given_an_http_url_with_a_personal_access_token_when_building_a_client_should_sign_in_with_it(
    harness: &TestHarness,
) {
    let root = harness.root_client().await.expect("Root client");
    let token = root
        .create_personal_access_token(TOKEN_NAME, PersonalAccessTokenExpiry::NeverExpire)
        .await
        .expect("Create token")
        .token;
    let address = harness.server().http_addr().expect("HTTP address");

    let client = IggyStreamConsumer::build_iggy_client(&format!("iggy+http://{token}@{address}"))
        .await
        .expect("An HTTP client signs in with the token of its URL");

    client
        .get_streams()
        .await
        .expect("A signed-in client reads the streams");
    client.shutdown().await.expect("Shut down client");
}

#[iggy_harness]
async fn given_a_stream_that_another_client_creates_late_when_building_with_topic_creation_should_create_the_topic(
    harness: &TestHarness,
) {
    let client = harness.root_client().await.expect("Root client");
    let creator = harness.root_client().await.expect("Creator client");
    let creating = tokio::spawn(async move {
        sleep(STREAM_CREATION_DELAY).await;
        creator
            .create_stream(STREAM_NAME, &StreamCreateOptions::default())
            .await
    });

    let mut consumer = IggyStreamConsumer::build(
        &client,
        &consumer_config(STREAM_NAME, ConsumerKind::Consumer, false),
    )
    .await
    .expect("The build waits for the stream, then creates the topic");

    creating
        .await
        .expect("Creator task")
        .expect("Create the stream");
    let stream_id = Identifier::named(STREAM_NAME).unwrap();
    let topics = client.get_topics(&stream_id).await.expect("Read topics");
    let topic_names: Vec<&str> = topics.iter().map(|topic| topic.name.as_str()).collect();
    assert_eq!(topic_names, vec![TOPIC_NAME]);
    consumer.shutdown().await.expect("Shut down consumer");
}

fn http_url(harness: &TestHarness) -> String {
    let address = harness.server().http_addr().expect("HTTP address");
    format!("iggy+http://{DEFAULT_ROOT_USERNAME}:{DEFAULT_ROOT_PASSWORD}@{address}")
}

fn consumer_config(stream: &str, kind: ConsumerKind, create_stream: bool) -> IggyConsumerConfig {
    IggyConsumerConfig::builder()
        .stream_name(stream)
        .topic_name(TOPIC_NAME)
        .consumer_name(CONSUMER_NAME)
        .consumer_kind(kind)
        .poll_options(PollOptions {
            count: 1,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .create_stream_if_not_exists(create_stream)
        .create_topic_if_not_exists(true)
        .partitions_count(1)
        .polling_strategy(PollingStrategy::first())
        .polling_retry_interval(NonZeroIggyDuration::ONE_SECOND)
        .init_retries(INIT_RETRIES)
        .init_interval(NonZeroIggyDuration::ONE_SECOND)
        .build()
}
