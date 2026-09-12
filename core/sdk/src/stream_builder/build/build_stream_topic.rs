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
    TopicClient, TopicCreateOptions, TopicDetails,
};

use crate::stream_builder::IggyConsumerConfig;
use tracing::{trace, warn};

/// Creates the stream and the topic of `config` when the server does not hold them yet.
///
/// A missing stream is created only when [`create_stream_if_not_exists()`] is set, and a missing
/// topic only when [`create_topic_if_not_exists()`] is set. When the switch is off, the function
/// logs a warning and returns `Ok(())`. So you can decide how a missing stream or topic should be handled.
///
/// A missing stream with the switch off leaves the topic alone as well, because the call returns
/// at that point. A topic created here gets [`partitions_count()`] partitions, and takes the server
/// defaults for message expiry and maximum size.
///
/// # Errors
///
/// - Any error raised while reading the stream or the topic from the server.
/// - Any error raised while creating the stream or the topic.
/// - [`IggyError::InvalidIdentifier`] when the name cannot be read from the stream or topic
///   identifier of the configuration.
///
/// [`create_stream_if_not_exists()`]: crate::prelude::IggyConsumerConfig::create_stream_if_not_exists
/// [`create_topic_if_not_exists()`]: crate::prelude::IggyConsumerConfig::create_topic_if_not_exists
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
        if !config.create_stream_if_not_exists() {
            warn!(
                "Stream {stream_name} does not exists and create stream is disabled. \
                If you want to create the stream automatically, please set create_stream_if_not_exists to true."
            );
            return Ok(());
        }

        trace!("Creating stream: {stream_name}");
        let _: StreamDetails = client
            .create_stream(stream_name, &StreamCreateOptions::default())
            .await?;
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
        let _: TopicDetails = client
            .create_topic(
                &stream_id,
                topic_name,
                &TopicCreateOptions {
                    partitions_count: Some(config.partitions_count()),
                    ..TopicCreateOptions::default()
                },
            )
            .await?;
    }

    Ok(())
}
