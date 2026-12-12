/* Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use crate::prelude::{
    Identifier, IggyClient, IggyError, StreamClient, StreamCreateOptions, StreamDetails,
    TopicClient, TopicCreateOptions,
};

use crate::stream_builder::IggyConsumerConfig;
use tokio::time::sleep;
use tracing::{trace, warn};

/// Creates the stream and the topic of `config` when the server does not hold them yet.
///
/// A missing stream is created only when [`create_stream_if_not_exists()`] is set, and a missing
/// topic only when [`create_topic_if_not_exists()`] is set. When the switch is off, the function
/// logs a warning and returns `Ok(())`. So you can decide how a missing stream or topic should be handled.
///
/// A topic needs its stream. When the stream is missing and only the topic switch is set, the
/// function waits for another process to create the stream: it looks the stream up again after
/// each [`init_interval()`], at most [`init_retries()`] times, and then creates the topic. A topic
/// that another process created in the meantime counts as created.
///
/// A topic created here gets [`partitions_count()`] partitions, and takes the server
/// defaults for message expiry and maximum size.
///
/// # Errors
///
/// - Any error raised while reading the stream or the topic from the server.
/// - Any error raised while creating the stream or the topic.
/// - [`IggyError::StreamNameNotFound`] when only the topic switch is set and the stream is still
///   missing after the retries.
/// - [`IggyError::InvalidIdentifier`] when the name cannot be read from the stream or topic
///   identifier of the configuration.
///
/// [`create_stream_if_not_exists()`]: crate::prelude::IggyConsumerConfig::create_stream_if_not_exists
/// [`create_topic_if_not_exists()`]: crate::prelude::IggyConsumerConfig::create_topic_if_not_exists
/// [`init_interval()`]: crate::prelude::IggyConsumerConfig::init_interval
/// [`init_retries()`]: crate::prelude::IggyConsumerConfig::init_retries
/// [`partitions_count()`]: crate::prelude::IggyConsumerConfig::partitions_count
pub async fn build_iggy_stream_topic_if_not_exists(
    client: &IggyClient,
    config: &IggyConsumerConfig,
) -> Result<(), IggyError> {
    let stream_name = config.stream_name();
    let topic_name = config.topic_name();

    let stream_id = Identifier::named(stream_name)?;
    let topic_id = Identifier::named(topic_name)?;

    trace!("Check if stream exists.");
    if client.get_stream(&stream_id).await?.is_none() {
        trace!("Check if stream should be created.");
        if config.create_stream_if_not_exists() {
            trace!("Creating stream: {stream_name}");
            let _: StreamDetails = client
                .create_stream(stream_name, &StreamCreateOptions::default())
                .await?;
        } else if config.create_topic_if_not_exists() {
            wait_for_stream(client, &stream_id, config).await?;
        } else {
            warn!(
                "Stream {stream_name} does not exists and create stream is disabled. \
                If you want to create the stream automatically, please set create_stream_if_not_exists to true."
            );
            return Ok(());
        }
    }

    trace!("Check if topic exists.");
    if client.get_topic(&stream_id, &topic_id).await?.is_none() {
        trace!("Check if topic should be created.");
        if !config.create_topic_if_not_exists() {
            warn!(
                "Topic {topic_name} for stream {stream_name} does not exists and create topic is disabled.\
            If you want to create the topic automatically, please set create_topic_if_not_exists to true."
            );
            return Ok(());
        }

        trace!("Create topic: {topic_name} for stream: {stream_name}");
        let created = client
            .create_topic(
                &stream_id,
                topic_name,
                &TopicCreateOptions {
                    partitions_count: Some(config.partitions_count()),
                    ..TopicCreateOptions::default()
                },
            )
            .await;
        // A process that creates the stream often creates the topic right after it. HTTP and the
        // binary transports report that duplicate with different errors, so look the topic up.
        if let Err(error) = created
            && !matches!(client.get_topic(&stream_id, &topic_id).await, Ok(Some(_)))
        {
            return Err(error);
        }
    }

    Ok(())
}

/// Looks the stream up again after each `init_interval`, at most `init_retries` times, until
/// another process created it.
async fn wait_for_stream(
    client: &IggyClient,
    stream_id: &Identifier,
    config: &IggyConsumerConfig,
) -> Result<(), IggyError> {
    let retries = config.init_retries().unwrap_or_default();
    let interval = config.init_interval();
    for retry in 1..=retries {
        warn!(
            "Stream: {stream_id} does not exist, so its topic cannot be created yet. Retrying ({retry}/{retries}) in {interval}..."
        );
        sleep(interval.get_duration()).await;
        if client.get_stream(stream_id).await?.is_some() {
            return Ok(());
        }
    }
    Err(IggyError::StreamNameNotFound(
        config.stream_name().to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client_wrappers::client_wrapper::ClientWrapper;
    use crate::links::fake_cluster::{Answer, FakeCluster, connected, endpoint, topic_body};
    use crate::prelude::{ConsumerKind, NonZeroIggyDuration};
    use crate::tcp::tcp_client::TcpClient;
    use iggy_binary_protocol::codes::{CREATE_TOPIC_CODE, GET_STREAM_CODE, GET_TOPIC_CODE};
    use iggy_binary_protocol::responses::streams::{GetStreamResponse, StreamResponse};
    use iggy_binary_protocol::{WireEncode, WireName, WireOptions};
    use std::sync::Arc;
    use tokio::time::Instant;

    const STREAM: &str = "stream";
    const TOPIC: &str = "topic";
    const METADATA_PRIMARY: u8 = 0;
    const PARTITIONS: u32 = 1;
    const INIT_RETRIES: u32 = 2;
    const INIT_INTERVAL: NonZeroIggyDuration = NonZeroIggyDuration::ONE_SECOND;

    #[tokio::test(start_paused = true)]
    async fn given_a_stream_that_never_appears_when_building_with_topic_creation_should_refuse_it_after_the_retries()
     {
        let cluster = FakeCluster::new(1);
        let client = client_on(&cluster).await;
        let started = Instant::now();

        let built = build_iggy_stream_topic_if_not_exists(&client, &config()).await;

        assert!(
            matches!(&built, Err(IggyError::StreamNameNotFound(name)) if name == STREAM),
            "{built:?}"
        );
        assert_eq!(cluster.count(GET_STREAM_CODE), INIT_RETRIES as usize + 1);
        assert!(started.elapsed() >= INIT_INTERVAL.get_duration() * INIT_RETRIES);
        assert_eq!(cluster.count(CREATE_TOPIC_CODE), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_topic_that_another_process_creates_first_when_building_should_count_it_as_created()
     {
        let duplicate = IggyError::TopicNameAlreadyExists(TOPIC.to_owned(), stream_id());
        let (client, cluster) = client_whose_topic_create_is_refused(duplicate).await;
        cluster.script(
            &endpoint(METADATA_PRIMARY),
            GET_TOPIC_CODE,
            [Answer::Body(topic_body(PARTITIONS))],
        );

        build_iggy_stream_topic_if_not_exists(&client, &config())
            .await
            .unwrap();

        assert_eq!(cluster.count(CREATE_TOPIC_CODE), 1);
        assert_eq!(cluster.count(GET_TOPIC_CODE), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_refused_topic_create_when_the_topic_is_still_missing_should_return_the_refusal()
     {
        let (client, cluster) =
            client_whose_topic_create_is_refused(IggyError::TooManyPartitions).await;
        cluster.script(
            &endpoint(METADATA_PRIMARY),
            GET_TOPIC_CODE,
            [Answer::Body(Vec::new())],
        );

        let built = build_iggy_stream_topic_if_not_exists(&client, &config()).await;

        assert!(
            matches!(built, Err(IggyError::TooManyPartitions)),
            "{built:?}"
        );
    }

    /// A client whose stream exists, whose first topic lookup finds nothing, and whose topic
    /// create is refused with `refusal`.
    async fn client_whose_topic_create_is_refused(
        refusal: IggyError,
    ) -> (IggyClient, Arc<FakeCluster>) {
        let cluster = FakeCluster::new(1);
        let primary = endpoint(METADATA_PRIMARY);
        cluster.script(&primary, GET_STREAM_CODE, [Answer::Body(stream_body())]);
        cluster.script(&primary, GET_TOPIC_CODE, [Answer::Body(Vec::new())]);
        cluster.script(&primary, CREATE_TOPIC_CODE, [Answer::Refuse(refusal)]);
        let client = client_on(&cluster).await;
        (client, cluster)
    }

    async fn client_on(cluster: &Arc<FakeCluster>) -> IggyClient {
        IggyClient::new(ClientWrapper::Tcp(TcpClient::from_links(
            connected(cluster, 1).await,
        )))
    }

    fn stream_body() -> Vec<u8> {
        GetStreamResponse {
            stream: StreamResponse {
                id: 1,
                created_at: 0,
                topics_count: 0,
                size_bytes: 0,
                messages_count: 0,
                name: WireName::new(STREAM).unwrap(),
                options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            },
            topics: Vec::new(),
        }
        .to_bytes()
        .to_vec()
    }

    fn stream_id() -> Identifier {
        Identifier::named(STREAM).unwrap()
    }

    fn config() -> IggyConsumerConfig {
        IggyConsumerConfig::builder()
            .stream_name(STREAM.to_owned())
            .topic_name(TOPIC.to_owned())
            .create_stream_if_not_exists(false)
            .create_topic_if_not_exists(true)
            .consumer_name("consumer".to_owned())
            .consumer_kind(ConsumerKind::Consumer)
            .polling_retry_interval(NonZeroIggyDuration::ONE_SECOND)
            .partitions_count(PARTITIONS)
            .init_retries(INIT_RETRIES)
            .init_interval(INIT_INTERVAL)
            .build()
    }
}
