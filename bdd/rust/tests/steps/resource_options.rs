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

use crate::common::global_context::GlobalContext;
use cucumber::when;
use iggy::prelude::{
    Identifier, IggyExpiry, StreamClient, StreamCreateOptions, StreamEncryptionKey,
    StreamUpdateOptions, TopicClient, TopicCreateOptions,
};

const KEY_LENGTH: usize = 32;

#[when(
    regex = r#"^I create a stream named "([^"]+)" with an encryption key of 32 bytes valued (\d+)$"#
)]
pub async fn when_create_stream_with_key(world: &mut GlobalContext, name: String, byte: u8) {
    create_keyed_stream(world, &name, byte).await;
}

#[when(regex = r#"^I create a stream named "([^"]+)" without an encryption key$"#)]
pub async fn when_create_stream_without_key(world: &mut GlobalContext, name: String) {
    let client = world.client.as_ref().expect("client");
    let stream = client
        .create_stream(&name, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    world.last_stream_id = Some(stream.id);
    world.last_stream_name = Some(stream.name);
    world.last_stream_key = None;
}

#[when(regex = r#"^I create a topic named "([^"]+)" with (\d+) partitions? in the stream$"#)]
pub async fn when_create_topic_in_stream(
    world: &mut GlobalContext,
    name: String,
    partitions_count: u32,
) {
    let client = world.client.as_ref().expect("client");
    let topic = client
        .create_topic(
            &stream_identifier(world),
            &name,
            &TopicCreateOptions {
                partitions_count: Some(partitions_count),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    world.last_topic_id = Some(topic.id);
    world.last_topic_name = Some(topic.name);
}

#[when(regex = r#"^I rename the stream to "([^"]+)"$"#)]
pub async fn when_rename_stream(world: &mut GlobalContext, name: String) {
    let client = world.client.as_ref().expect("client");
    client
        .update_stream(
            &stream_identifier(world),
            &StreamUpdateOptions {
                name: Some(name),
                ..StreamUpdateOptions::default()
            },
        )
        .await
        .expect("rename stream");
}

async fn create_keyed_stream(world: &mut GlobalContext, name: &str, byte: u8) {
    let key = StreamEncryptionKey::try_from([byte; KEY_LENGTH].as_slice()).expect("32 bytes");
    let client = world.client.as_ref().expect("client");
    let stream = client
        .create_stream(
            name,
            &StreamCreateOptions {
                encryption_key: Some(key.clone()),
                ..StreamCreateOptions::default()
            },
        )
        .await
        .expect("create keyed stream");
    world.last_stream_id = Some(stream.id);
    world.last_stream_name = Some(stream.name);
    world.last_stream_key = Some(key);
}

fn stream_identifier(world: &GlobalContext) -> Identifier {
    Identifier::numeric(world.last_stream_id.expect("stream created")).expect("stream id")
}
