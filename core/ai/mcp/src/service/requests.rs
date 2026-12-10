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

#![expect(
    clippy::struct_field_names,
    reason = "the field names are the argument names of the MCP tools"
)]

use std::collections::{BTreeMap, HashMap};

use iggy::prelude;
use rmcp::schemars::{self, JsonSchema};
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RetainedOperation {
    #[schemars(
        description = "operation_id from an uncertain or blocked tool error, as a decimal string"
    )]
    pub operation_id: String,
}

/// The page parameters of the list tools.
#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct PageParams {
    #[schemars(
        description = "page parameter: most items of the page (optional, 1 to 1000, defaults to 100). \
                       With limit or cursor, a list tool returns one page"
    )]
    pub limit: Option<u32>,

    #[schemars(
        description = "page parameter: the next value of a page, to read the page after it (optional). \
                       Give the same other parameters as for that page. The last page has no next"
    )]
    pub cursor: Option<String>,

    #[schemars(
        description = "page parameter: order of the items (optional, one of 'id', 'created'; defaults to 'id'). \
                       Partitions and consumer groups come in id order for both, because their ids follow creation"
    )]
    pub order: Option<String>,

    #[schemars(description = "page parameter: descending order (optional, defaults to false)")]
    pub descending: Option<bool>,
}

/// The page parameters of the lists of named entities. A list tool that gets
/// neither `limit` nor `cursor` returns the whole list, in the order and with
/// the name filter of the other parameters.
#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct NamedPageParams {
    #[serde(flatten)]
    pub page: PageParams,

    #[schemars(
        description = "page parameter: only the items whose name holds this text (optional, case-sensitive)"
    )]
    pub name: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetStream {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateStream {
    #[schemars(description = "stream name (required, must be unique)")]
    pub name: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateStream {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,
    #[schemars(description = "new name, must be unique (optional)")]
    pub name: Option<String>,
    #[schemars(
        description = "setting names to return to their defaults, checked by the Iggy server (optional)"
    )]
    #[serde(default)]
    pub reset: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteStream {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetTopics {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[serde(flatten)]
    pub page: NamedPageParams,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetTopic {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateTopic {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "name (required, must be unique)")]
    pub name: String,

    #[schemars(
        description = "partitions count (required, zero creates a topic with no partitions. Add partitions before sending messages)"
    )]
    pub partitions_count: u32,

    #[schemars(description = "compression algorithm (optional, can be one of 'none', 'gzip')")]
    pub compression_algorithm: Option<String>,

    #[schemars(description = "message expiry like '7 days' or 'unlimited' (optional)")]
    pub message_expiry: Option<String>,

    #[schemars(description = "maximum size (optional)")]
    pub max_size: Option<String>,

    #[schemars(
        description = "additional options as string key-values, e.g. {\"segment_size\": \"128 MiB\"}; \
                       keys are validated by the Iggy server (optional)"
    )]
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateTopic {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "new name, must be unique in the stream (optional)")]
    pub name: Option<String>,

    #[schemars(description = "message expiry like '7 days' or 'unlimited' (optional)")]
    pub message_expiry: Option<String>,

    #[schemars(description = "maximum size like '15 GB' or 'unlimited' (optional)")]
    pub max_size: Option<String>,

    #[schemars(
        description = "setting names to return to their defaults, e.g. message_expiry. Keys are \
                       validated by the Iggy server (optional)"
    )]
    #[serde(default)]
    pub reset: Vec<String>,

    #[schemars(
        description = "other updatable settings as string key-values, a key left out keeps its \
                       current value (optional)"
    )]
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteTopic {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetPartitions {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[serde(flatten)]
    pub page: PageParams,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreatePartitions {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partitions count (required, must be greater than 0)")]
    pub partitions_count: u32,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeletePartitions {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partitions count (required, must be greater than 0)")]
    pub partitions_count: u32,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteSegments {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partition identifier (number)")]
    pub partition_id: u32,

    #[schemars(description = "segments count (required, must be greater than 0)")]
    pub segments_count: u32,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PollMessages {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partition identifier (optional, number)")]
    pub partition_id: Option<u32>,

    #[schemars(
        description = "polling strategy (optional, one of 'offset', 'first', 'last', 'next', \
                       'timestamp'; defaults to 'offset'; 'next' resumes from the stored consumer \
                       offset and always auto-commits; unknown values fall back to 'offset')"
    )]
    pub strategy: Option<String>,

    #[schemars(
        description = "offset to start from (optional, used with strategy 'offset', defaults to 0)"
    )]
    pub offset: Option<u64>,

    #[schemars(
        description = "timestamp to start from (optional, microseconds from Unix Epoch, used with \
                       strategy 'timestamp', defaults to now)"
    )]
    pub timestamp: Option<u64>,

    #[schemars(
        description = "count (optional, must be greater than 0); one reply stops at 1 MiB of messages, so it can return fewer than count"
    )]
    pub count: Option<u32>,

    #[schemars(description = "auto commit (optional, boolean)")]
    pub auto_commit: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SendMessages {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(
        description = "partition identifier (optional, number, used with partitioning 'partition', \
                       defaults to 0)"
    )]
    pub partition_id: Option<u32>,

    #[schemars(
        description = "partitioning (optional, one of 'balanced', 'key', 'partition'; defaults to \
                       'balanced'; 'key' requires messages_key, 'partition' uses partition_id; \
                       unknown values fall back to 'balanced')"
    )]
    pub partitioning: Option<String>,

    #[schemars(description = "messages key (optional, string, required with partitioning 'key')")]
    pub messages_key: Option<String>,

    #[schemars(description = "messages collection")]
    pub messages: Vec<Message>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Message {
    #[schemars(description = "message identifier (optional, number)")]
    pub id: Option<u128>,

    #[schemars(
        description = "message payload as a UTF-8 string, which poll_messages returns base64 encoded"
    )]
    pub payload: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetClient {
    #[schemars(description = "client identifier (number)")]
    pub client_id: u32,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Snapshot {
    #[schemars(
        description = "compression (optional, one of 'stored', 'deflated', 'bzip2', 'zstd', 'lzma', 'xz'; defaults to 'deflated'; unknown values fall back to 'deflated')"
    )]
    pub compression: Option<String>,

    #[schemars(
        description = "snapshot types (optional, any of 'filesystem_overview', 'process_list', 'resource_usage', 'test', 'server_logs', 'server_config', 'all'; defaults to all types; unknown values are ignored, so a list with no known type collects all types, including server logs and configuration; 'all' together with any other known type, including a second 'all', is rejected)"
    )]
    pub types: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetConsumerGroup {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "consumer group identifier (name or number)")]
    pub group_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetConsumerGroups {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[serde(flatten)]
    pub page: NamedPageParams,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateConsumerGroup {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "consumer group name (required, must be unique)")]
    pub name: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteConsumerGroup {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "consumer group identifier (name or number)")]
    pub group_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetConsumerOffset {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partition identifier (optional, number)")]
    pub partition_id: Option<u32>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct StoreConsumerOffset {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partition identifier (optional, number)")]
    pub partition_id: Option<u32>,

    #[schemars(description = "offset (required, number)")]
    pub offset: u64,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteConsumerOffset {
    #[schemars(description = "stream identifier (name or number)")]
    pub stream_id: String,

    #[schemars(description = "topic identifier (name or number)")]
    pub topic_id: String,

    #[schemars(description = "partition identifier (optional, number)")]
    pub partition_id: Option<u32>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreatePersonalAccessToken {
    #[schemars(description = "personal access token name")]
    pub name: String,

    #[schemars(
        description = "personal access token expiry like '7 days' or 'unlimited' (optional; when omitted, the token never expires)"
    )]
    pub expiry: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeletePersonalAccessToken {
    #[schemars(description = "personal access token name")]
    pub name: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetUser {
    #[schemars(description = "user identifier (name or number)")]
    pub user_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateUser {
    #[schemars(description = "username")]
    pub username: String,

    #[schemars(description = "password")]
    pub password: String,

    #[schemars(description = "whether the user can sign in (optional, defaults to true)")]
    pub active: Option<bool>,

    #[schemars(description = "permissions (optional, a flag left out is false)")]
    pub permissions: Option<Permissions>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct UpdateUser {
    #[schemars(description = "user identifier (name or number)")]
    pub user_id: String,

    #[schemars(description = "username (optional)")]
    pub username: Option<String>,

    #[schemars(description = "active (optional)")]
    pub active: Option<bool>,

    #[schemars(
        description = "setting names to return to their defaults, checked by the Iggy server (optional)"
    )]
    #[serde(default)]
    pub reset: Vec<String>,

    #[schemars(
        description = "other updatable settings as string key-values, a key left out keeps its \
                       current value (optional)"
    )]
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct UpdatePermissions {
    #[schemars(description = "user identifier (name or number)")]
    pub user_id: String,

    #[schemars(
        description = "the complete new permissions, which replace the current ones. A flag left out is false, and leaving permissions out removes all of them (optional)"
    )]
    pub permissions: Option<Permissions>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteUser {
    #[schemars(description = "user identifier (name or number)")]
    pub user_id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ChangePassword {
    #[schemars(description = "user identifier (name or number)")]
    pub user_id: String,

    #[schemars(description = "current password")]
    pub current_password: String,

    #[schemars(description = "new password")]
    pub new_password: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Permissions {
    #[schemars(description = "global permissions (optional)")]
    pub global: Option<GlobalPermissions>,

    #[schemars(description = "stream permissions (optional)")]
    pub streams: Option<HashMap<usize, StreamPermissions>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GlobalPermissions {
    #[schemars(description = "manage servers (optional, defaults to false)")]
    pub manage_servers: Option<bool>,

    #[schemars(description = "read servers (optional, defaults to false)")]
    pub read_servers: Option<bool>,

    #[schemars(description = "manage users (optional, defaults to false)")]
    pub manage_users: Option<bool>,

    #[schemars(description = "read users (optional, defaults to false)")]
    pub read_users: Option<bool>,

    #[schemars(description = "manage streams (optional, defaults to false)")]
    pub manage_streams: Option<bool>,

    #[schemars(description = "read streams (optional, defaults to false)")]
    pub read_streams: Option<bool>,

    #[schemars(description = "manage topics (optional, defaults to false)")]
    pub manage_topics: Option<bool>,

    #[schemars(description = "read topics (optional, defaults to false)")]
    pub read_topics: Option<bool>,

    #[schemars(description = "poll messages (optional, defaults to false)")]
    pub poll_messages: Option<bool>,

    #[schemars(description = "send messages (optional, defaults to false)")]
    pub send_messages: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct StreamPermissions {
    #[schemars(description = "manage stream (optional, defaults to false)")]
    pub manage_stream: Option<bool>,

    #[schemars(description = "read stream (optional, defaults to false)")]
    pub read_stream: Option<bool>,

    #[schemars(description = "manage topics (optional, defaults to false)")]
    pub manage_topics: Option<bool>,

    #[schemars(description = "read topics (optional, defaults to false)")]
    pub read_topics: Option<bool>,

    #[schemars(description = "poll messages (optional, defaults to false)")]
    pub poll_messages: Option<bool>,

    #[schemars(description = "send messages (optional, defaults to false)")]
    pub send_messages: Option<bool>,

    #[schemars(description = "topics permissions (optional)")]
    pub topics: Option<HashMap<usize, TopicPermissions>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TopicPermissions {
    #[schemars(description = "manage topic (optional, defaults to false)")]
    pub manage_topic: Option<bool>,

    #[schemars(description = "read topic (optional, defaults to false)")]
    pub read_topic: Option<bool>,

    #[schemars(description = "poll messages (optional, defaults to false)")]
    pub poll_messages: Option<bool>,

    #[schemars(description = "send messages (optional, defaults to false)")]
    pub send_messages: Option<bool>,
}

impl From<Permissions> for prelude::Permissions {
    fn from(permissions: Permissions) -> Self {
        Self {
            global: permissions.global.map_or_default(std::convert::Into::into),
            streams: permissions.streams.map(|streams| {
                streams
                    .into_iter()
                    .map(|(id, stream)| (id, stream.into()))
                    .collect()
            }),
        }
    }
}

impl From<GlobalPermissions> for prelude::GlobalPermissions {
    fn from(permissions: GlobalPermissions) -> Self {
        Self {
            manage_servers: permissions.manage_servers.unwrap_or_default(),
            read_servers: permissions.read_servers.unwrap_or_default(),
            manage_users: permissions.manage_users.unwrap_or_default(),
            read_users: permissions.read_users.unwrap_or_default(),
            manage_streams: permissions.manage_streams.unwrap_or_default(),
            read_streams: permissions.read_streams.unwrap_or_default(),
            manage_topics: permissions.manage_topics.unwrap_or_default(),
            read_topics: permissions.read_topics.unwrap_or_default(),
            poll_messages: permissions.poll_messages.unwrap_or_default(),
            send_messages: permissions.send_messages.unwrap_or_default(),
        }
    }
}

impl From<StreamPermissions> for prelude::StreamPermissions {
    fn from(permissions: StreamPermissions) -> Self {
        Self {
            manage_stream: permissions.manage_stream.unwrap_or_default(),
            read_stream: permissions.read_stream.unwrap_or_default(),
            manage_topics: permissions.manage_topics.unwrap_or_default(),
            read_topics: permissions.read_topics.unwrap_or_default(),
            poll_messages: permissions.poll_messages.unwrap_or_default(),
            send_messages: permissions.send_messages.unwrap_or_default(),
            topics: permissions.topics.map(|topics| {
                topics
                    .into_iter()
                    .map(|(id, topic)| (id, topic.into()))
                    .collect()
            }),
        }
    }
}

impl From<TopicPermissions> for prelude::TopicPermissions {
    fn from(permissions: TopicPermissions) -> Self {
        Self {
            manage_topic: permissions.manage_topic.unwrap_or_default(),
            read_topic: permissions.read_topic.unwrap_or_default(),
            poll_messages: permissions.poll_messages.unwrap_or_default(),
            send_messages: permissions.send_messages.unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::handler::server::common::schema_for_type;
    use rmcp::schemars::schema_for;
    use std::collections::BTreeSet;

    #[test]
    fn given_stream_tool_schema_when_describing_should_exclude_encryption_key() {
        for schema in [schema_for!(CreateStream), schema_for!(UpdateStream)] {
            let properties = schema
                .get("properties")
                .and_then(|properties| properties.as_object())
                .expect("object schema");
            for secret_route in ["encryption_key", "options", "raw"] {
                assert!(
                    !properties.contains_key(secret_route),
                    "stream tools must not accept {secret_route}"
                );
            }
        }

        let smuggled = [
            r#"{"name":"orders","encryption_key":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}"#,
            r#"{"name":"orders","options":{"encryption_key":"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="}}"#,
        ];
        for body in smuggled {
            assert!(
                serde_json::from_str::<CreateStream>(body).is_err(),
                "{body}"
            );
        }
        let rename: UpdateStream =
            serde_json::from_str(r#"{"stream_id":"orders","name":"orders-v2"}"#)
                .expect("a rename still parses");
        assert_eq!(rename.name.as_deref(), Some("orders-v2"));
    }

    #[test]
    fn given_list_tool_schemas_when_describing_should_hold_optional_page_parameters_at_the_top() {
        const PAGE: [&str; 4] = ["limit", "cursor", "order", "descending"];
        for (tool, schema, ids, named) in [
            (
                "get_streams",
                schema_for_type::<NamedPageParams>(),
                &[][..],
                true,
            ),
            (
                "get_topics",
                schema_for_type::<GetTopics>(),
                &["stream_id"][..],
                true,
            ),
            (
                "get_consumer_groups",
                schema_for_type::<GetConsumerGroups>(),
                &["stream_id", "topic_id"][..],
                true,
            ),
            (
                "get_partitions",
                schema_for_type::<GetPartitions>(),
                &["stream_id", "topic_id"][..],
                false,
            ),
        ] {
            let properties: BTreeSet<&str> = schema
                .get("properties")
                .and_then(|properties| properties.as_object())
                .expect("object schema")
                .keys()
                .map(String::as_str)
                .collect();
            let mut expected: BTreeSet<&str> = ids.iter().chain(&PAGE).copied().collect();
            if named {
                let _: bool = expected.insert("name");
            }
            assert_eq!(properties, expected, "{tool}");

            let required: BTreeSet<&str> = schema
                .get("required")
                .and_then(|required| required.as_array())
                .map_or_default(|required| required.iter().filter_map(|id| id.as_str()).collect());
            assert_eq!(required, ids.iter().copied().collect(), "{tool}");

            let description = schema
                .get("description")
                .and_then(|description| description.as_str())
                .unwrap_or_default();
            assert_eq!(
                description.contains("whole list"),
                named,
                "{tool}: only a list of named entities is whole without page parameters"
            );
        }
    }

    #[test]
    fn given_update_topic_with_retired_compression_when_parsing_should_refuse() {
        let body = r#"{"stream_id":"orders","topic_id":"events","name":"events-v2","compression_algorithm":"gzip"}"#;

        assert!(serde_json::from_str::<UpdateTopic>(body).is_err());
    }
}
