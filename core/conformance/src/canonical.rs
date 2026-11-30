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

//! The canonical JSON forms of call results.
//!
//! Every agent returns these forms, and the orchestrator decodes each result
//! into its type before it compares values. The types reject unknown fields,
//! so a misnamed field fails a test even when the test does not mention it.
//! Field names follow the Rust SDK types. Sizes are plain byte counts, and an
//! option map uses the HTTP JSON form of the shared codec fixtures.

use bytes::Bytes;
use iggy_common::{
    ClusterMetadata, ClusterNode, ConsumerGroupDetails, ConsumerGroupMember, GlobalPermissions,
    HeaderKey, HeaderKind, HeaderValue, IdentityInfo, IggyError, IggyMessage, IggyMessageHeader,
    OptionSpec, Partition, PolledMessages, ResourceOptions, Stream, StreamDetails, Topic,
    TopicDetails, UserInfoDetails, UserStatus, resource_options_json,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// An option of a stream or a topic: the value as reversible text, its kind
/// and whether a client set it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OptionEntry {
    pub value: String,
    pub kind: String,
    pub explicit: bool,
}

pub type Options = BTreeMap<String, OptionEntry>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityResult {
    pub user_id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamResult {
    pub id: u32,
    pub name: String,
    pub created_at: u64,
    pub size_bytes: u64,
    pub messages_count: u64,
    pub topics_count: u32,
    pub options: Options,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamDetailsResult {
    pub id: u32,
    pub name: String,
    pub created_at: u64,
    pub size_bytes: u64,
    pub messages_count: u64,
    pub topics_count: u32,
    pub topics: Vec<TopicResult>,
    pub options: Options,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicResult {
    pub id: u32,
    pub name: String,
    pub created_at: u64,
    pub size_bytes: u64,
    pub messages_count: u64,
    pub partitions_count: u32,
    pub options: Options,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicDetailsResult {
    pub id: u32,
    pub name: String,
    pub created_at: u64,
    pub size_bytes: u64,
    pub messages_count: u64,
    pub partitions_count: u32,
    pub partitions: Vec<PartitionResult>,
    pub options: Options,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionResult {
    pub id: u32,
    pub created_at: u64,
    pub segments_count: u32,
    pub current_offset: u64,
    pub size_bytes: u64,
    pub messages_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolledMessagesResult {
    pub partition_id: u32,
    pub current_offset: u64,
    pub count: u32,
    pub messages: Vec<MessageResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageResult {
    pub offset: u64,
    /// The u128 id as decimal text, which no JSON number holds exactly.
    pub id: String,
    pub timestamp: u64,
    pub origin_timestamp: u64,
    pub checksum: u64,
    /// The payload as UTF-8 text, absent when it is not valid UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<String>,
    pub payload_hex: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, HeaderEntry>,
}

/// A user header: its kind and its value as reversible text, as in an option.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderEntry {
    pub kind: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerGroupResult {
    pub id: u32,
    pub name: String,
    pub partitions_count: u32,
    pub members_count: u32,
    pub members: Vec<MemberResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberResult {
    pub id: u32,
    pub partitions_count: u32,
    pub partitions: Vec<u32>,
}

/// The reply of a raw request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawResult {
    pub payload_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OptionSpecResult {
    pub key: String,
    pub kind: String,
    pub updatable: bool,
    pub resettable: bool,
    pub secret: bool,
    pub read_only: bool,
    pub critical: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserDetailsResult {
    pub id: u32,
    pub username: String,
    /// `active` or `inactive`.
    pub status: String,
    pub created_at: u64,
    /// Global permissions only. Stream permissions are not in format 1.
    pub permissions: Option<PermissionsResult>,
    pub options: Options,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionsResult {
    pub global: GlobalPermissionsResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalPermissionsResult {
    pub manage_servers: bool,
    pub read_servers: bool,
    pub manage_users: bool,
    pub read_users: bool,
    pub manage_streams: bool,
    pub read_streams: bool,
    pub manage_topics: bool,
    pub read_topics: bool,
    pub poll_messages: bool,
    pub send_messages: bool,
}

/// One message of a consumer, with the partition that it came from.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceivedMessageResult {
    pub partition_id: u32,
    pub message: MessageResult,
}

/// The cluster roster that a node gives a client, with the addresses that
/// the node advertises to that client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterMetadataResult {
    pub name: String,
    pub nodes: Vec<ClusterNodeResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterNodeResult {
    pub replica_id: u8,
    pub name: String,
    pub ip: String,
    pub endpoints: EndpointsResult,
    /// `leader` or `follower`.
    pub role: String,
    /// `healthy`, `starting`, `stopping`, `unreachable`, `maintenance` or
    /// `unknown`.
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EndpointsResult {
    pub tcp: u16,
    pub quic: u16,
    pub http: u16,
    pub websocket: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionInfoResult {
    /// The address of the node that the client talks to now.
    pub server_address: String,
}

// Each conversion destructures its Rust type without `..`, so a new field of
// an SDK type fails the build until its form takes the field or drops it by
// name.

impl TryFrom<&OptionSpec> for OptionSpecResult {
    type Error = IggyError;

    fn try_from(spec: &OptionSpec) -> Result<Self, IggyError> {
        let OptionSpec {
            key,
            kind,
            updatable,
            resettable,
            secret,
            read_only,
            critical,
            default_value: _,
            description: _,
        } = spec;
        Ok(Self {
            key: key.clone(),
            kind: kind_text(*kind)?,
            updatable: *updatable,
            resettable: *resettable,
            secret: *secret,
            read_only: *read_only,
            critical: *critical,
        })
    }
}

impl TryFrom<&UserInfoDetails> for UserDetailsResult {
    type Error = IggyError;

    fn try_from(user: &UserInfoDetails) -> Result<Self, IggyError> {
        let UserInfoDetails {
            id,
            created_at,
            status,
            username,
            permissions,
            options: user_options,
        } = user;
        Ok(Self {
            id: *id,
            username: username.clone(),
            status: status_text(*status).to_owned(),
            created_at: created_at.as_micros(),
            permissions: permissions.as_ref().map(|permissions| PermissionsResult {
                global: GlobalPermissionsResult::from(&permissions.global),
            }),
            options: options(user_options)?,
        })
    }
}

impl From<&GlobalPermissions> for GlobalPermissionsResult {
    fn from(global: &GlobalPermissions) -> Self {
        let GlobalPermissions {
            manage_servers,
            read_servers,
            manage_users,
            read_users,
            manage_streams,
            read_streams,
            manage_topics,
            read_topics,
            poll_messages,
            send_messages,
        } = *global;
        Self {
            manage_servers,
            read_servers,
            manage_users,
            read_users,
            manage_streams,
            read_streams,
            manage_topics,
            read_topics,
            poll_messages,
            send_messages,
        }
    }
}

#[must_use]
pub fn status_text(status: UserStatus) -> &'static str {
    match status {
        UserStatus::Active => "active",
        UserStatus::Inactive => "inactive",
    }
}

impl From<&IdentityInfo> for IdentityResult {
    fn from(identity: &IdentityInfo) -> Self {
        let IdentityInfo {
            user_id,
            access_token: _,
        } = identity;
        Self { user_id: *user_id }
    }
}

impl TryFrom<&Stream> for StreamResult {
    type Error = IggyError;

    fn try_from(stream: &Stream) -> Result<Self, IggyError> {
        let Stream {
            id,
            created_at,
            name,
            size,
            messages_count,
            topics_count,
            options: stream_options,
        } = stream;
        Ok(Self {
            id: *id,
            name: name.clone(),
            created_at: created_at.as_micros(),
            size_bytes: size.as_bytes_u64(),
            messages_count: *messages_count,
            topics_count: *topics_count,
            options: options(stream_options)?,
        })
    }
}

impl TryFrom<&StreamDetails> for StreamDetailsResult {
    type Error = IggyError;

    fn try_from(stream: &StreamDetails) -> Result<Self, IggyError> {
        let StreamDetails {
            id,
            created_at,
            name,
            size,
            messages_count,
            topics_count,
            topics,
            options: stream_options,
        } = stream;
        Ok(Self {
            id: *id,
            name: name.clone(),
            created_at: created_at.as_micros(),
            size_bytes: size.as_bytes_u64(),
            messages_count: *messages_count,
            topics_count: *topics_count,
            topics: topics
                .iter()
                .map(TopicResult::try_from)
                .collect::<Result<_, _>>()?,
            options: options(stream_options)?,
        })
    }
}

impl TryFrom<&Topic> for TopicResult {
    type Error = IggyError;

    fn try_from(topic: &Topic) -> Result<Self, IggyError> {
        let Topic {
            id,
            created_at,
            name,
            size,
            messages_count,
            partitions_count,
            options: topic_options,
        } = topic;
        Ok(Self {
            id: *id,
            name: name.clone(),
            created_at: created_at.as_micros(),
            size_bytes: size.as_bytes_u64(),
            messages_count: *messages_count,
            partitions_count: *partitions_count,
            options: options(topic_options)?,
        })
    }
}

impl TryFrom<&TopicDetails> for TopicDetailsResult {
    type Error = IggyError;

    fn try_from(topic: &TopicDetails) -> Result<Self, IggyError> {
        let TopicDetails {
            id,
            created_at,
            name,
            size,
            messages_count,
            partitions_count,
            partitions,
            options: topic_options,
        } = topic;
        Ok(Self {
            id: *id,
            name: name.clone(),
            created_at: created_at.as_micros(),
            size_bytes: size.as_bytes_u64(),
            messages_count: *messages_count,
            partitions_count: *partitions_count,
            partitions: partitions.iter().map(PartitionResult::from).collect(),
            options: options(topic_options)?,
        })
    }
}

impl From<&Partition> for PartitionResult {
    fn from(partition: &Partition) -> Self {
        let Partition {
            id,
            created_at,
            segments_count,
            current_offset,
            size,
            messages_count,
            context: _,
            members: _,
            in_sync_members: _,
        } = partition;
        Self {
            id: *id,
            created_at: created_at.as_micros(),
            segments_count: *segments_count,
            current_offset: *current_offset,
            size_bytes: size.as_bytes_u64(),
            messages_count: *messages_count,
        }
    }
}

impl TryFrom<&PolledMessages> for PolledMessagesResult {
    type Error = IggyError;

    fn try_from(polled: &PolledMessages) -> Result<Self, IggyError> {
        // The private fields of `PolledMessages` stay out of reach here.
        let PolledMessages {
            partition_id,
            current_offset,
            count,
            messages,
            ..
        } = polled;
        Ok(Self {
            partition_id: *partition_id,
            current_offset: *current_offset,
            count: *count,
            messages: messages
                .iter()
                .map(MessageResult::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl TryFrom<&IggyMessage> for MessageResult {
    type Error = IggyError;

    fn try_from(message: &IggyMessage) -> Result<Self, IggyError> {
        let IggyMessage {
            header,
            payload,
            user_headers: _,
        } = message;
        let IggyMessageHeader {
            checksum,
            id,
            offset,
            timestamp,
            origin_timestamp,
            user_headers_length: _,
            payload_length: _,
            reserved: _,
        } = header;
        // The user headers decode through the SDK, as an application reads them.
        let headers = message
            .user_headers_map()?
            .unwrap_or_default()
            .iter()
            .map(|(key, value)| Ok((header_key(key), header_entry(value)?)))
            .collect::<Result<_, IggyError>>()?;
        Ok(Self {
            offset: *offset,
            id: id.to_string(),
            timestamp: *timestamp,
            origin_timestamp: *origin_timestamp,
            checksum: *checksum,
            payload: utf8(payload),
            payload_hex: hex::encode(payload),
            headers,
        })
    }
}

impl From<&ConsumerGroupDetails> for ConsumerGroupResult {
    fn from(group: &ConsumerGroupDetails) -> Self {
        let ConsumerGroupDetails {
            id,
            name,
            partitions_count,
            members_count,
            members,
        } = group;
        Self {
            id: *id,
            name: name.clone(),
            partitions_count: *partitions_count,
            members_count: *members_count,
            members: members.iter().map(MemberResult::from).collect(),
        }
    }
}

impl From<&ConsumerGroupMember> for MemberResult {
    fn from(member: &ConsumerGroupMember) -> Self {
        let ConsumerGroupMember {
            id,
            partitions_count,
            partitions,
        } = member;
        Self {
            id: *id,
            partitions_count: *partitions_count,
            partitions: partitions.clone(),
        }
    }
}

impl From<&ClusterMetadata> for ClusterMetadataResult {
    fn from(metadata: &ClusterMetadata) -> Self {
        let ClusterMetadata { name, nodes } = metadata;
        Self {
            name: name.clone(),
            nodes: nodes.iter().map(ClusterNodeResult::from).collect(),
        }
    }
}

impl From<&ClusterNode> for ClusterNodeResult {
    fn from(node: &ClusterNode) -> Self {
        let ClusterNode {
            replica_id,
            name,
            ip,
            endpoints,
            role,
            status,
        } = node;
        Self {
            replica_id: *replica_id,
            name: name.clone(),
            ip: ip.clone(),
            endpoints: EndpointsResult {
                tcp: endpoints.tcp,
                quic: endpoints.quic,
                http: endpoints.http,
                websocket: endpoints.websocket,
            },
            role: lowercase_name(role),
            status: lowercase_name(status),
        }
    }
}

/// The serde name of a role or a status, which is lowercase.
fn lowercase_name<T: Serialize>(value: &T) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// The HTTP JSON form of an option map, which the codec fixtures share.
fn options(options: &ResourceOptions) -> Result<Options, IggyError> {
    options
        .iter()
        .map(|(key, option)| {
            Ok((
                header_key(key),
                OptionEntry {
                    value: resource_options_json::encode_value(&option.value)?,
                    kind: kind_name(&option.value)?,
                    explicit: option.explicit,
                },
            ))
        })
        .collect()
}

fn header_entry(value: &HeaderValue) -> Result<HeaderEntry, IggyError> {
    Ok(HeaderEntry {
        kind: kind_name(value)?,
        value: resource_options_json::encode_value(value)?,
    })
}

fn kind_name(value: &HeaderValue) -> Result<String, IggyError> {
    kind_text(value.kind())
}

fn kind_text(kind: HeaderKind) -> Result<String, IggyError> {
    match serde_json::to_value(kind) {
        Ok(serde_json::Value::String(name)) => Ok(name),
        _ => Err(IggyError::InvalidFormat),
    }
}

fn header_key(key: &HeaderKey) -> String {
    String::from_utf8_lossy(key.as_bytes()).into_owned()
}

fn utf8(payload: &Bytes) -> Option<String> {
    std::str::from_utf8(payload).ok().map(str::to_owned)
}
