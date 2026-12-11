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

//! Seeds: async fns that fill a started server with test data before a
//! test runs. `#[iggy_harness(seed = ...)]` and `start_with_seed` call them
//! with a root client.

use iggy::prelude::StreamCreateOptions;
use iggy::prelude::UserCreateOptions;
use iggy::prelude::{IggyClient, StreamClient, TopicClient, TopicCreateOptions};
use iggy_common::{
    Consumer, Durability, Identifier, IggyExpiry, IggyMessage, MaxTopicSize, Partitioning,
    PersonalAccessTokenExpiry, UserStatus,
};
use iggy_common::{
    ConsumerGroupClient, ConsumerOffsetClient, MessageClient, PersonalAccessTokenClient, UserClient,
};
use std::error::Error;

/// Seed error type for compatibility.
pub type SeedError = Box<dyn Error + Send + Sync>;

/// Standard names used by MCP seed functions.
pub mod names {
    pub use crate::harness::helpers::USER_PASSWORD;

    /// The stream of every named seed.
    pub const STREAM: &str = "test_stream";
    /// The first topic in [`STREAM`], with one partition.
    pub const TOPIC: &str = "test_topic";
    /// The second topic of [`super::connector_multi_topic_stream`].
    pub const TOPIC_2: &str = "test_topic_2";
    /// The payload of the one message that [`super::mcp_standard`] sends.
    pub const MESSAGE_PAYLOAD: &str = "test_message";
    /// The consumer group of [`super::mcp_standard`].
    pub const CONSUMER_GROUP: &str = "test_consumer_group";
    /// The consumer whose offset [`super::mcp_standard`] stores.
    pub const CONSUMER: &str = "mcp";
    /// The user of [`super::mcp_standard`], with the password
    /// [`USER_PASSWORD`].
    pub const USER: &str = "test_user";
    /// The name of the root token of [`super::mcp_standard`].
    pub const PERSONAL_ACCESS_TOKEN: &str = "test_personal_access_token";
}

/// Creates a single stream named "test".
///
/// # Errors
///
/// When the server refuses the stream, for example because it exists.
pub async fn stream_only(client: &IggyClient) -> Result<(), SeedError> {
    client
        .create_stream("test", &StreamCreateOptions::default())
        .await?;
    Ok(())
}

/// Creates a stream with a topic.
///
/// # Errors
///
/// When the server refuses the stream or the topic.
pub async fn stream_with_topic(client: &IggyClient) -> Result<(), SeedError> {
    client
        .create_stream("test_stream", &StreamCreateOptions::default())
        .await?;
    client
        .create_topic(
            &"test_stream".try_into()?,
            "test_topic",
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                max_topic_size: Some(MaxTopicSize::Unlimited),
                ..TopicCreateOptions::default()
            },
        )
        .await?;
    Ok(())
}

/// Seed for connector tests: creates stream and topic that connector will subscribe to.
/// The connector tests live in apache/iggy-connectors.
///
/// # Errors
///
/// When the server refuses the stream or the topic.
pub async fn connector_stream(client: &IggyClient) -> Result<(), SeedError> {
    let stream_id: Identifier = names::STREAM.try_into()?;

    client
        .create_stream(names::STREAM, &StreamCreateOptions::default())
        .await?;

    client
        .create_topic(
            &stream_id,
            names::TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;

    Ok(())
}

/// Seed for multi-topic connector tests: creates stream with two topics.
///
/// Both topics must exist before connector runtime starts (runtime health check
/// validates all configured topics).
/// The connector tests live in apache/iggy-connectors.
///
/// # Errors
///
/// When the server refuses the stream or a topic.
pub async fn connector_multi_topic_stream(client: &IggyClient) -> Result<(), SeedError> {
    let stream_id: Identifier = names::STREAM.try_into()?;

    client
        .create_stream(names::STREAM, &StreamCreateOptions::default())
        .await?;

    client
        .create_topic(
            &stream_id,
            names::TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;

    client
        .create_topic(
            &stream_id,
            names::TOPIC_2,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                messages_required_to_save: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;

    Ok(())
}

/// Standard MCP test data: stream, topic, message, consumer group, consumer offset, user, PAT.
///
/// # Errors
///
/// When the server refuses one of the requests. The seed stops at the first
/// error and leaves what it created.
pub async fn mcp_standard(client: &IggyClient) -> Result<(), SeedError> {
    let stream_id: Identifier = names::STREAM.try_into()?;
    let topic_id: Identifier = names::TOPIC.try_into()?;

    client
        .create_stream(names::STREAM, &StreamCreateOptions::default())
        .await?;

    client
        .create_topic(
            &stream_id,
            names::TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await?;

    let mut messages = vec![
        IggyMessage::builder()
            .payload(names::MESSAGE_PAYLOAD.into())
            .build()?,
    ];

    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        )
        .await?;

    let consumer = Consumer::new(Identifier::named(names::CONSUMER)?);
    client
        .store_consumer_offset(&consumer, &stream_id, &topic_id, Some(0), 0)
        .await?;

    client
        .create_consumer_group(&stream_id, &topic_id, names::CONSUMER_GROUP)
        .await?;

    client
        .create_user(
            names::USER,
            names::USER_PASSWORD,
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await?;

    client
        .create_personal_access_token(
            names::PERSONAL_ACCESS_TOKEN,
            PersonalAccessTokenExpiry::NeverExpire,
        )
        .await?;

    Ok(())
}
