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

//! The canonical forms of the Rust SDK types.
//!
//! Each conversion destructures its SDK type, so a new field of an SDK type
//! fails the build until the form takes the field or drops it by name. The
//! conversions live in the agent, so a change of an SDK type edits only the
//! agent, never the judge.

use crate::canonical::{
    CacheMetricsResult, ClientConsumerGroupResult, ClientInfoDetailsResult, ClientInfoResult,
    ClusterMetadataResult, ClusterNodeResult, ConsumerGroupResult, ConsumerGroupSummaryResult,
    ConsumerOffsetResult, EndpointsResult, GlobalPermissionsResult, HeaderEntryResult,
    HeaderFieldResult, IdentityResult, MemberResult, MessageResult, OptionEntry, OptionSpecResult,
    Options, PartitionResult, PermissionsResult, PersonalAccessTokenResult, PolledMessagesResult,
    RawPersonalAccessTokenResult, StatsResult, StreamDetailsResult, StreamResult,
    TopicDetailsResult, TopicResult, UserDetailsResult, UserResult,
};
use crate::protocol::Reply;
use bytes::Bytes;
use iggy_common::{
    CacheMetrics, CacheMetricsKey, ClientInfo, ClientInfoDetails, ClusterMetadata, ClusterNode,
    ConsumerGroup, ConsumerGroupDetails, ConsumerGroupInfo, ConsumerGroupMember,
    ConsumerOffsetInfo, GlobalPermissions, HeaderKey, HeaderValue, IdentityInfo, IggyError,
    IggyMessage, IggyMessageHeader, OptionSpec, Partition, PersonalAccessTokenInfo, PolledMessages,
    RawPersonalAccessToken, ResourceOptions, Stats, Stream, StreamDetails, Topic, TopicDetails,
    TransportEndpoints, UserInfo, UserInfoDetails, resource_options_json,
};

/// An SDK value that the agent cannot write in its canonical form. It is a
/// fault of the agent, so it answers `failure`, never an SDK error code.
#[derive(Debug, thiserror::Error)]
pub enum ConvertError {
    #[error("the user headers of a message do not decode: {0}")]
    Headers(IggyError),
    #[error("a header or option value has no text form: {0}")]
    Text(IggyError),
}

impl From<ConvertError> for Reply {
    fn from(error: ConvertError) -> Self {
        Self::Failure(format!("canonical form: {error}"))
    }
}

impl From<&OptionSpec> for OptionSpecResult {
    fn from(spec: &OptionSpec) -> Self {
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
        Self {
            key: key.clone(),
            kind: kind.to_string(),
            updatable: *updatable,
            resettable: *resettable,
            secret: *secret,
            read_only: *read_only,
            critical: *critical,
        }
    }
}

impl TryFrom<&UserInfoDetails> for UserDetailsResult {
    type Error = ConvertError;

    fn try_from(user: &UserInfoDetails) -> Result<Self, ConvertError> {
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
            status: status.to_string(),
            created_at: created_at.as_micros(),
            permissions: permissions.as_ref().map(|permissions| PermissionsResult {
                global: GlobalPermissionsResult::from(&permissions.global),
            }),
            options: options(user_options)?,
        })
    }
}

impl TryFrom<&UserInfo> for UserResult {
    type Error = ConvertError;

    fn try_from(user: &UserInfo) -> Result<Self, ConvertError> {
        let UserInfo {
            id,
            created_at,
            status,
            username,
            options: user_options,
        } = user;
        Ok(Self {
            id: *id,
            username: username.clone(),
            status: status.to_string(),
            created_at: created_at.as_micros(),
            options: options(user_options)?,
        })
    }
}

impl From<&PersonalAccessTokenInfo> for PersonalAccessTokenResult {
    fn from(token: &PersonalAccessTokenInfo) -> Self {
        let PersonalAccessTokenInfo { name, expiry_at } = token;
        Self {
            name: name.clone(),
            expiry_at: expiry_at.map(|at| at.as_micros()),
        }
    }
}

impl From<&RawPersonalAccessToken> for RawPersonalAccessTokenResult {
    fn from(token: &RawPersonalAccessToken) -> Self {
        let RawPersonalAccessToken { token } = token;
        Self {
            token: token.clone(),
        }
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
    type Error = ConvertError;

    fn try_from(stream: &Stream) -> Result<Self, ConvertError> {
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
    type Error = ConvertError;

    fn try_from(stream: &StreamDetails) -> Result<Self, ConvertError> {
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
    type Error = ConvertError;

    fn try_from(topic: &Topic) -> Result<Self, ConvertError> {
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
    type Error = ConvertError;

    fn try_from(topic: &TopicDetails) -> Result<Self, ConvertError> {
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
    type Error = ConvertError;

    fn try_from(polled: &PolledMessages) -> Result<Self, ConvertError> {
        // `PolledMessages` has private fields, so `..` stays here. A test
        // compares the fields of its JSON form with this form instead.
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
    type Error = ConvertError;

    fn try_from(message: &IggyMessage) -> Result<Self, ConvertError> {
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
            .user_headers_map()
            .map_err(ConvertError::Headers)?
            .unwrap_or_default()
            .iter()
            .map(|(key, value)| {
                Ok(HeaderEntryResult {
                    key: header_key(key)?,
                    value: header_value(value)?,
                })
            })
            .collect::<Result<_, ConvertError>>()?;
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

impl From<&ConsumerGroup> for ConsumerGroupSummaryResult {
    fn from(group: &ConsumerGroup) -> Self {
        let ConsumerGroup {
            id,
            name,
            partitions_count,
            members_count,
        } = group;
        Self {
            id: *id,
            name: name.clone(),
            partitions_count: *partitions_count,
            members_count: *members_count,
        }
    }
}

impl From<&ClientInfo> for ClientInfoResult {
    fn from(client: &ClientInfo) -> Self {
        let ClientInfo {
            client_id,
            user_id,
            address,
            transport,
            consumer_groups_count,
        } = client;
        Self {
            client_id: *client_id,
            user_id: *user_id,
            address: address.clone(),
            transport: transport.clone(),
            consumer_groups_count: *consumer_groups_count,
        }
    }
}

impl From<&ClientInfoDetails> for ClientInfoDetailsResult {
    fn from(client: &ClientInfoDetails) -> Self {
        let ClientInfoDetails {
            client_id,
            user_id,
            address,
            transport,
            consumer_groups_count,
            consumer_groups,
        } = client;
        Self {
            client_id: *client_id,
            user_id: *user_id,
            address: address.clone(),
            transport: transport.clone(),
            consumer_groups_count: *consumer_groups_count,
            consumer_groups: consumer_groups
                .iter()
                .map(|group| {
                    let ConsumerGroupInfo {
                        stream_id,
                        topic_id,
                        group_id,
                    } = group;
                    ClientConsumerGroupResult {
                        stream_id: *stream_id,
                        topic_id: *topic_id,
                        group_id: *group_id,
                    }
                })
                .collect(),
        }
    }
}

impl From<&Stats> for StatsResult {
    fn from(stats: &Stats) -> Self {
        let Stats {
            process_id,
            cpu_usage,
            total_cpu_usage,
            memory_usage,
            total_memory,
            available_memory,
            run_time,
            start_time,
            read_bytes,
            written_bytes,
            messages_size_bytes,
            streams_count,
            topics_count,
            partitions_count,
            segments_count,
            messages_count,
            clients_count,
            consumer_groups_count,
            hostname,
            os_name,
            os_version,
            kernel_version,
            iggy_server_version,
            iggy_server_semver,
            cache_metrics,
            threads_count,
            free_disk_space,
            total_disk_space,
            open_files_count,
            open_files_limit,
        } = stats;
        Self {
            process_id: *process_id,
            cpu_usage: f64::from(*cpu_usage),
            total_cpu_usage: f64::from(*total_cpu_usage),
            memory_usage: memory_usage.as_bytes_u64(),
            total_memory: total_memory.as_bytes_u64(),
            available_memory: available_memory.as_bytes_u64(),
            run_time: run_time.as_micros(),
            start_time: start_time.as_micros(),
            read_bytes: read_bytes.as_bytes_u64(),
            written_bytes: written_bytes.as_bytes_u64(),
            messages_size_bytes: messages_size_bytes.as_bytes_u64(),
            streams_count: *streams_count,
            topics_count: *topics_count,
            partitions_count: *partitions_count,
            segments_count: *segments_count,
            messages_count: *messages_count,
            clients_count: *clients_count,
            consumer_groups_count: *consumer_groups_count,
            hostname: hostname.clone(),
            os_name: os_name.clone(),
            os_version: os_version.clone(),
            kernel_version: kernel_version.clone(),
            iggy_server_version: iggy_server_version.clone(),
            iggy_server_semver: *iggy_server_semver,
            cache_metrics: cache_metrics
                .iter()
                .map(|(key, metrics)| {
                    let CacheMetricsKey {
                        stream_id,
                        topic_id,
                        partition_id,
                    } = key;
                    let CacheMetrics {
                        hits,
                        misses,
                        hit_ratio,
                    } = metrics;
                    CacheMetricsResult {
                        stream_id: *stream_id,
                        topic_id: *topic_id,
                        partition_id: *partition_id,
                        hits: *hits,
                        misses: *misses,
                        hit_ratio: f64::from(*hit_ratio),
                    }
                })
                .collect(),
            threads_count: *threads_count,
            free_disk_space: free_disk_space.as_bytes_u64(),
            total_disk_space: total_disk_space.as_bytes_u64(),
            open_files_count: *open_files_count,
            open_files_limit: *open_files_limit,
        }
    }
}

impl From<&ConsumerOffsetInfo> for ConsumerOffsetResult {
    fn from(offset: &ConsumerOffsetInfo) -> Self {
        let ConsumerOffsetInfo {
            partition_id,
            current_offset,
            stored_offset,
        } = offset;
        Self {
            partition_id: *partition_id,
            current_offset: *current_offset,
            stored_offset: *stored_offset,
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
            endpoints: EndpointsResult::from(endpoints),
            role: role.to_string(),
            status: status.to_string(),
        }
    }
}

impl From<&TransportEndpoints> for EndpointsResult {
    fn from(endpoints: &TransportEndpoints) -> Self {
        let TransportEndpoints {
            tcp,
            quic,
            http,
            websocket,
        } = *endpoints;
        Self {
            tcp,
            quic,
            http,
            websocket,
        }
    }
}

/// The HTTP JSON form of an option map, which the codec fixtures share.
fn options(options: &ResourceOptions) -> Result<Options, ConvertError> {
    options
        .iter()
        .map(|(key, option)| {
            Ok((
                String::from_utf8_lossy(key.as_bytes()).into_owned(),
                OptionEntry {
                    value: resource_options_json::encode_value(&option.value)
                        .map_err(ConvertError::Text)?,
                    kind: option.value.kind().to_string(),
                    explicit: option.explicit,
                },
            ))
        })
        .collect()
}

/// A key holds the kinds and the sizes of a value, so it takes the text form
/// of a value.
fn header_key(key: &HeaderKey) -> Result<HeaderFieldResult, ConvertError> {
    let value = HeaderValue::from_raw_bytes(key.kind(), key.value()).map_err(ConvertError::Text)?;
    header_value(&value)
}

fn header_value(value: &HeaderValue) -> Result<HeaderFieldResult, ConvertError> {
    Ok(HeaderFieldResult {
        kind: value.kind().to_string(),
        value: resource_options_json::encode_value(value).map_err(ConvertError::Text)?,
    })
}

fn utf8(payload: &Bytes) -> Option<String> {
    std::str::from_utf8(payload).ok().map(str::to_owned)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "tests check side effects and validation errors"
)]
mod tests {
    use super::*;
    use crate::api::{MessageArg, Method};
    use crate::protocol::EntityKind;
    use iggy_common::UserHeaders;
    use std::collections::BTreeSet;

    /// The conversion of `PolledMessages` cannot list its private fields, so
    /// this test pins the fields of its JSON form instead.
    #[test]
    fn given_polled_messages_when_serialized_should_have_the_fields_that_the_form_reads() {
        let json = serde_json::to_value(PolledMessages::empty()).unwrap();
        let fields: BTreeSet<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            fields,
            BTreeSet::from([
                "context",
                "count",
                "current_offset",
                "messages",
                "partition_id"
            ])
        );
    }

    #[test]
    fn given_a_raw_key_and_a_string_key_with_the_same_bytes_when_converting_should_keep_both() {
        let mut headers = UserHeaders::new();
        headers.insert(
            HeaderKey::try_from("trace").unwrap(),
            HeaderValue::try_from("text").unwrap(),
        );
        headers.insert(
            HeaderKey::try_from(b"trace".as_slice()).unwrap(),
            HeaderValue::from(true),
        );
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"p"))
            .user_headers(headers)
            .build()
            .unwrap();
        let form = MessageResult::try_from(&message).unwrap();
        let mut keys: Vec<(String, String)> = form
            .headers
            .iter()
            .map(|header| (header.key.kind.clone(), header.key.value.clone()))
            .collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                ("raw".to_owned(), "dHJhY2U=".to_owned()),
                ("string".to_owned(), "trace".to_owned())
            ]
        );
    }

    #[test]
    fn given_a_header_argument_when_sent_and_converted_should_give_the_same_text() {
        let arg: MessageArg = serde_json::from_value(serde_json::json!({
            "payload": "p",
            "headers": [{"key": {"kind": "uint32", "value": "7"}, "value": {"kind": "float64", "value": "0x3ff0000000000000"}}]
        }))
        .unwrap();
        let header = &arg.headers[0];
        let key = header_key(
            &HeaderKey::from_raw_bytes(header.key.0.kind(), header.key.0.value()).unwrap(),
        )
        .unwrap();
        assert_eq!((key.kind.as_str(), key.value.as_str()), ("uint32", "7"));
        assert_eq!(
            header_value(&header.value.0).unwrap().value,
            "0x3ff0000000000000"
        );
        let result = serde_json::to_value(PolledMessagesResult {
            partition_id: 0,
            current_offset: 0,
            count: 0,
            messages: vec![],
        })
        .unwrap();
        assert!(
            Method::PollMessages
                .check_result(EntityKind::Client, &result)
                .is_ok()
        );
    }
}
