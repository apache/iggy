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

use crate::Validatable;
use crate::error::IggyError;
use comfy_table::Table;
use comfy_table::presets::ASCII_NO_BORDERS;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Display;

/// `Permissions` is used to define the permissions of a user.
///
/// It consists of global permissions and stream permissions.
/// Global permissions are applied to all streams.
/// Stream permissions are applied to a specific stream.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Default)]
pub struct Permissions {
    /// Global permissions are applied to all streams.
    pub global: GlobalPermissions,

    /// Stream permissions are applied to a specific stream, keyed by stream ID.
    ///
    /// The server refuses a grant on a stream or topic that does not exist, and
    /// a delete of a stream or topic removes every grant on it. A new stream or
    /// topic can reuse a deleted ID, so a grant must not outlive its target.
    pub streams: Option<BTreeMap<usize, StreamPermissions>>,
}

/// `GlobalPermissions` are applied to all streams without a need to specify them one by one in the `streams` field.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one permission"
)]
pub struct GlobalPermissions {
    /// `manage_servers` permission allows to manage the servers and includes all the permissions of `read_servers`.
    pub manage_servers: bool,

    /// `read_servers` permission allows to invoke the following methods:
    /// - `get_stats`
    /// - `get_clients`
    /// - `get_client`
    pub read_servers: bool,

    /// `manage_users` permission allows to manage the users and includes all the permissions of `read_users`.
    /// Additionally, the following methods can be invoked:
    /// - `create_user`
    /// - `update_user`
    /// - `delete_user`
    /// - `update_permissions`
    /// - `change_password`
    pub manage_users: bool,

    /// `read_users` permission allows to invoke the following methods:
    /// - `get_user`
    /// - `get_users`
    pub read_users: bool,

    /// `manage_streams` permission allows to manage the streams and includes all the permissions of `read_streams`.
    /// Also, it allows to manage all the topics of a stream, thus it has all the permissions of `manage_topics`.
    /// Additionally, the following methods can be invoked:
    /// - `create_stream`
    /// - `update_stream`
    /// - `delete_stream`
    pub manage_streams: bool,

    /// `read_streams` permission allows to read the streams and includes all the permissions of `read_topics`.
    /// Additionally, the following methods can be invoked:
    /// - `get_stream`
    /// - `get_streams`
    pub read_streams: bool,

    /// `manage_topics` permission allows to manage the topics and includes all the permissions of `read_topics`.
    /// Also, it allows to manage all the partitions of a topic, thus it has all the permissions of `manage_topic`.
    /// Additionally, the following methods can be invoked:
    /// - `create_topic`
    /// - `update_topic`
    /// - `delete_topic`
    pub manage_topics: bool,

    /// `read_topics` permission allows to read the topics, manage consumer groups, and includes all the permissions of `poll_messages`.
    /// Additionally, the following methods can be invoked:
    /// - `get_topic`
    /// - `get_topics`
    /// - `get_consumer_group`
    /// - `get_consumer_groups`
    /// - `join_consumer_group`
    /// - `leave_consumer_group`
    /// - `create_consumer_group`
    /// - `delete_consumer_group`
    pub read_topics: bool,

    /// `poll_messages` permission allows to poll messages from all the streams and theirs topics.
    pub poll_messages: bool,

    /// `send_messages` permission allows to send messages to all the streams and theirs topics.
    pub send_messages: bool,
}

/// `StreamPermissions` are applied to a specific stream and its all topics. If you want to define granular permissions for each topic, use the `topics` field.
///
/// These permissions do not override the global permissions, but extend them, and allow more granular control over the streams and the users that can access them.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one permission"
)]
pub struct StreamPermissions {
    /// `manage_stream` permission allows to manage the stream and includes all the permissions of `read_stream`.
    /// Also, it allows to manage all the topics of a stream, thus it has all the permissions of `manage_topics`.
    /// Additionally, the following methods can be invoked:
    /// - `create_stream`
    /// - `update_stream`
    /// - `delete_stream`
    pub manage_stream: bool,

    /// `read_stream` permission allows to read the stream and includes all the permissions of `read_topics`.
    /// Also, it allows to read all the messages of a topic, thus it has all the permissions of `poll_messages`.
    /// Additionally, the following methods can be invoked:
    /// - `get_stream`
    /// - `get_streams`
    pub read_stream: bool,

    /// `manage_topics` permission allows to manage the topics and includes all the permissions of `read_topics`.
    /// Also, it allows to manage all the partitions of a topic, thus it has all the permissions of `manage_topic`.
    /// Additionally, the following methods can be invoked:
    /// - `create_topic`
    /// - `update_topic`
    /// - `delete_topic`
    pub manage_topics: bool,

    /// `read_topics` permission allows to read the topics, manage consumer groups, and includes all the permissions of `poll_messages`.
    pub read_topics: bool,

    /// `poll_messages` permission allows to poll messages from the stream and its topics.
    pub poll_messages: bool,

    /// `send_messages` permission allows to send messages to the stream and its topics.
    pub send_messages: bool,

    /// The `topics` field allows to define the granular permissions for each topic of a stream.
    pub topics: Option<BTreeMap<usize, TopicPermissions>>,
}

/// `TopicPermissions` are applied to a specific topic of a stream. This is the lowest level of permissions.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one permission"
)]
pub struct TopicPermissions {
    /// `manage_topic` permission allows to manage the topic and includes all the permissions of `read_topic`.
    pub manage_topic: bool,

    /// `read_topic` permission allows to read the topic, manage consumer groups, and includes all the permissions of `poll_messages`.
    pub read_topic: bool,

    /// `poll_messages` permission allows to poll messages from the topic.
    pub poll_messages: bool,

    /// `send_messages` permission allows to send messages to the topic.
    pub send_messages: bool,
}

impl Permissions {
    /// Every global permission and no stream permissions: what the root user
    /// holds.
    #[must_use]
    pub const fn root() -> Self {
        Self {
            global: GlobalPermissions {
                manage_servers: true,
                read_servers: true,
                manage_users: true,
                read_users: true,
                manage_streams: true,
                read_streams: true,
                manage_topics: true,
                read_topics: true,
                poll_messages: true,
                send_messages: true,
            },
            streams: None,
        }
    }
}

impl Validatable<IggyError> for Permissions {
    /// Stream and topic IDs are `u32` on the wire, so a wider key would be
    /// truncated into a grant on another stream or topic.
    fn validate(&self) -> Result<(), IggyError> {
        for (&stream_id, stream) in self.streams.iter().flatten() {
            validate_id(stream_id)?;
            for &topic_id in stream.topics.iter().flat_map(BTreeMap::keys) {
                validate_id(topic_id)?;
            }
        }
        Ok(())
    }
}

fn validate_id(id: usize) -> Result<(), IggyError> {
    u32::try_from(id)
        .map(|_| ())
        .map_err(|_| IggyError::InvalidIdentifier)
}

impl Display for Permissions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "manage_servers: {}", self.global.manage_servers)?;
        writeln!(f, "read_servers: {}", self.global.read_servers)?;
        writeln!(f, "manage_users: {}", self.global.manage_users)?;
        writeln!(f, "read_users: {}", self.global.read_users)?;
        writeln!(f, "manage_streams: {}", self.global.manage_streams)?;
        writeln!(f, "read_streams: {}", self.global.read_streams)?;
        writeln!(f, "manage_topics: {}", self.global.manage_topics)?;
        writeln!(f, "read_topics: {}", self.global.read_topics)?;
        writeln!(f, "poll_messages: {}", self.global.poll_messages)?;
        writeln!(f, "send_messages: {}", self.global.send_messages)?;
        if let Some(streams) = &self.streams {
            for (stream_id, stream) in streams {
                writeln!(f, "stream_id: {stream_id}")?;
                writeln!(f, "manage_stream: {}", stream.manage_stream)?;
                writeln!(f, "read_stream: {}", stream.read_stream)?;
                writeln!(f, "manage_topics: {}", stream.manage_topics)?;
                writeln!(f, "read_topics: {}", stream.read_topics)?;
                writeln!(f, "poll_messages: {}", stream.poll_messages)?;
                writeln!(f, "send_messages: {}", stream.send_messages)?;
                if let Some(topics) = &stream.topics {
                    for (topic_id, topic) in topics {
                        writeln!(f, "topic_id: {topic_id}")?;
                        writeln!(f, "manage_topic: {}", topic.manage_topic)?;
                        writeln!(f, "read_topic: {}", topic.read_topic)?;
                        writeln!(f, "poll_messages: {}", topic.poll_messages)?;
                        writeln!(f, "send_messages: {}", topic.send_messages)?;
                    }
                }
            }
        }
        Ok(())
    }
}

impl From<GlobalPermissions> for Table {
    fn from(value: GlobalPermissions) -> Self {
        let mut table = Self::new();

        let _: &mut Self = table.load_style(ASCII_NO_BORDERS);
        let _: &mut Self = table.set_header(vec!["Permission", "Value"]);
        let _: &mut Self = table.add_row(vec![
            "Manage Servers",
            value.manage_servers.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Read Servers",
            value.read_servers.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Manage Users",
            value.manage_users.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec!["Read Users", value.read_users.to_string().as_str()]);
        let _: &mut Self = table.add_row(vec![
            "Manage Streams",
            value.manage_streams.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Read Streams",
            value.read_streams.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Manage Topics",
            value.manage_topics.to_string().as_str(),
        ]);
        let _: &mut Self =
            table.add_row(vec!["Read Topics", value.read_topics.to_string().as_str()]);
        let _: &mut Self = table.add_row(vec![
            "Poll Messages",
            value.poll_messages.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Send Messages",
            value.send_messages.to_string().as_str(),
        ]);

        table
    }
}

impl From<&TopicPermissions> for Table {
    fn from(value: &TopicPermissions) -> Self {
        let mut table = Self::new();

        let _: &mut Self = table.load_style(ASCII_NO_BORDERS);
        let _: &mut Self = table.set_header(vec!["Permission", "Value"]);
        let _: &mut Self = table.add_row(vec![
            "Manage Topic",
            value.manage_topic.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec!["Read Topic", value.read_topic.to_string().as_str()]);
        let _: &mut Self = table.add_row(vec![
            "Poll Messages",
            value.poll_messages.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Send Messages",
            value.send_messages.to_string().as_str(),
        ]);

        table
    }
}

impl From<&StreamPermissions> for Table {
    fn from(value: &StreamPermissions) -> Self {
        let mut table = Self::new();

        let _: &mut Self = table.load_style(ASCII_NO_BORDERS);
        let _: &mut Self = table.set_header(vec!["Permission", "Value"]);
        let _: &mut Self = table.add_row(vec![
            "Manage Stream",
            value.manage_stream.to_string().as_str(),
        ]);
        let _: &mut Self =
            table.add_row(vec!["Read Stream", value.read_stream.to_string().as_str()]);
        let _: &mut Self = table.add_row(vec![
            "Manage Topics",
            value.manage_topics.to_string().as_str(),
        ]);
        let _: &mut Self =
            table.add_row(vec!["Read Topics", value.read_topics.to_string().as_str()]);
        let _: &mut Self = table.add_row(vec![
            "Poll Messages",
            value.poll_messages.to_string().as_str(),
        ]);
        let _: &mut Self = table.add_row(vec![
            "Send Messages",
            value.send_messages.to_string().as_str(),
        ]);

        if let Some(topics) = &value.topics {
            for (topic_id, topic_permissions) in topics {
                let topic_table: Self = topic_permissions.into();
                let _: &mut Self = table.add_row(vec![
                    format!("Topic: {topic_id}").as_str(),
                    format!("{topic_table}").as_str(),
                ]);
            }
        }

        table
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_ID: usize = u32::MAX as usize;

    fn permissions(stream_id: usize, topic_id: usize) -> Permissions {
        Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                stream_id,
                StreamPermissions {
                    topics: Some(BTreeMap::from([(topic_id, TopicPermissions::default())])),
                    ..StreamPermissions::default()
                },
            )])),
        }
    }

    #[test]
    fn given_ids_within_u32_when_validating_should_accept() {
        assert!(Permissions::root().validate().is_ok());
        assert!(permissions(0, 0).validate().is_ok());
        assert!(permissions(MAX_ID, MAX_ID).validate().is_ok());
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn given_id_above_u32_when_validating_should_refuse() {
        for wide in [permissions(MAX_ID + 1, 0), permissions(0, MAX_ID + 1)] {
            assert!(matches!(wide.validate(), Err(IggyError::InvalidIdentifier)));
        }
    }
}
