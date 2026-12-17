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
//! and every field must be present, so a misnamed or dropped field fails a
//! test even when the test does not mention it. Only `payload` of a message
//! is absent, when the payload is not UTF-8. Field names follow the Rust SDK
//! types. Sizes are plain byte counts, and an option map uses the HTTP JSON
//! form of the shared codec fixtures. The Rust agent fills these forms in
//! `agent/forms.rs`.

use serde::{Deserialize, Deserializer, Serialize};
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
    /// The user headers in any order, `[]` for none. A key has a kind of its
    /// own, so a `raw` key and a `string` key with the same bytes are two
    /// headers.
    pub headers: Vec<HeaderEntryResult>,
}

/// A user header of a message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderEntryResult {
    pub key: HeaderFieldResult,
    pub value: HeaderFieldResult,
}

/// A header key or value: its kind and its reversible text, as in an option.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderFieldResult {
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

/// The offset that a consumer or a consumer group stored in one partition.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerOffsetResult {
    pub partition_id: u32,
    pub current_offset: u64,
    pub stored_offset: u64,
}

/// A consumer group in the list of the groups of a topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerGroupSummaryResult {
    pub id: u32,
    pub name: String,
    pub partitions_count: u32,
    pub members_count: u32,
}

/// The reply of a raw request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawResult {
    pub payload_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per property of an option, as the canonical result form has it"
)]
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
    /// Global permissions only, or null for a user without permissions.
    /// Stream permissions are not in format 1. The field is never absent.
    #[serde(deserialize_with = "nullable")]
    pub permissions: Option<PermissionsResult>,
    pub options: Options,
}

/// A user in the list of users.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserResult {
    pub id: u32,
    pub username: String,
    /// `active` or `inactive`.
    pub status: String,
    pub created_at: u64,
    pub options: Options,
}

/// A personal access token in the list of the tokens of a user. The list
/// never holds the secret.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonalAccessTokenResult {
    pub name: String,
    /// Microseconds, or null for a token that never expires. The field is
    /// never absent.
    #[serde(deserialize_with = "nullable")]
    pub expiry_at: Option<u64>,
}

/// The secret of a new personal access token, which only its create returns.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawPersonalAccessTokenResult {
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionsResult {
    pub global: GlobalPermissionsResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per global permission, as the canonical result form has it"
)]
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

/// A connected client in the list of clients.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientInfoResult {
    pub client_id: u32,
    /// Null for a client that has not signed in. The field is never absent.
    #[serde(deserialize_with = "nullable")]
    pub user_id: Option<u32>,
    pub address: String,
    pub transport: String,
    pub consumer_groups_count: u32,
}

/// A connected client with the consumer groups that it joined.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientInfoDetailsResult {
    pub client_id: u32,
    #[serde(deserialize_with = "nullable")]
    pub user_id: Option<u32>,
    pub address: String,
    pub transport: String,
    pub consumer_groups_count: u32,
    pub consumer_groups: Vec<ClientConsumerGroupResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_field_names,
    reason = "the field names are the result keys of the canonical form"
)]
pub struct ClientConsumerGroupResult {
    pub stream_id: u32,
    pub topic_id: u32,
    pub group_id: u32,
}

/// The stats of a server. Sizes are byte counts, `run_time` is a duration and
/// `start_time` a timestamp, both in microseconds.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatsResult {
    pub process_id: u32,
    pub cpu_usage: f64,
    pub total_cpu_usage: f64,
    pub memory_usage: u64,
    pub total_memory: u64,
    pub available_memory: u64,
    pub run_time: u64,
    pub start_time: u64,
    pub read_bytes: u64,
    pub written_bytes: u64,
    pub messages_size_bytes: u64,
    pub streams_count: u32,
    pub topics_count: u32,
    pub partitions_count: u32,
    pub segments_count: u32,
    pub messages_count: u64,
    pub clients_count: u32,
    pub consumer_groups_count: u32,
    pub hostname: String,
    pub os_name: String,
    pub os_version: String,
    pub kernel_version: String,
    pub iggy_server_version: String,
    /// Null when the version is not a semantic version. The field is never
    /// absent.
    #[serde(deserialize_with = "nullable")]
    pub iggy_server_semver: Option<u32>,
    /// The cache metrics of each partition, in any order.
    pub cache_metrics: Vec<CacheMetricsResult>,
    pub threads_count: u32,
    pub free_disk_space: u64,
    pub total_disk_space: u64,
    pub open_files_count: u64,
    pub open_files_limit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheMetricsResult {
    pub stream_id: u32,
    pub topic_id: u32,
    pub partition_id: u32,
    pub hits: u64,
    pub misses: u64,
    pub hit_ratio: f64,
}

/// The archive of a snapshot, as hex.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotResult {
    pub payload_hex: String,
}

/// One page of a list. `next` is the cursor of the next page as its text,
/// or null on the last page. The field is never absent.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageResult<T> {
    pub items: Vec<T>,
    #[serde(deserialize_with = "nullable")]
    pub next: Option<String>,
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

/// An `Option` field that must be present and may be null. Without
/// `deserialize_with`, serde reads an absent field as `None`.
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "tests check side effects and validation errors"
)]
mod tests {
    use super::*;
    use crate::wire::RESULT_FIELDS;
    use serde::de::value::StrDeserializer;
    use serde::de::{self, DeserializeSeed, IntoDeserializer, MapAccess, SeqAccess, Visitor};
    use serde_json::{Value, json};
    use std::cell::RefCell;
    use std::collections::BTreeSet;
    use std::fmt;

    #[test]
    fn given_a_user_without_the_permissions_key_when_decoding_should_fail() {
        let mut user = json!({
            "id": 1, "username": "u", "status": "active", "created_at": 1,
            "permissions": null, "options": {}
        });
        assert!(serde_json::from_value::<UserDetailsResult>(user.clone()).is_ok());
        user.as_object_mut().unwrap().remove("permissions");
        let error = serde_json::from_value::<UserDetailsResult>(user).unwrap_err();
        assert!(error.to_string().contains("permissions"), "{error}");
    }

    #[test]
    fn given_a_message_without_headers_or_with_null_headers_when_decoding_should_fail() {
        let mut message = json!({
            "offset": 0, "id": "1", "timestamp": 1, "origin_timestamp": 1, "checksum": 1,
            "payload_hex": "ff", "headers": []
        });
        assert!(serde_json::from_value::<MessageResult>(message.clone()).is_ok());
        message["headers"] = Value::Null;
        assert!(serde_json::from_value::<MessageResult>(message.clone()).is_err());
        message.as_object_mut().unwrap().remove("headers");
        assert!(serde_json::from_value::<MessageResult>(message).is_err());
    }

    /// Every u64 field of every form travels as text, by the names in
    /// `RESULT_FIELDS`. The tracer walks the forms, so a new u64 field that
    /// the list leaves out fails here.
    #[test]
    fn given_the_canonical_forms_when_tracing_should_find_the_u64_fields_of_the_wire_list() {
        let numbers = RefCell::new(Numbers::default());
        trace::<IdentityResult>(&numbers);
        trace::<StreamResult>(&numbers);
        trace::<StreamDetailsResult>(&numbers);
        trace::<TopicResult>(&numbers);
        trace::<TopicDetailsResult>(&numbers);
        trace::<PolledMessagesResult>(&numbers);
        trace::<ConsumerGroupResult>(&numbers);
        trace::<ConsumerOffsetResult>(&numbers);
        trace::<ConsumerGroupSummaryResult>(&numbers);
        trace::<RawResult>(&numbers);
        trace::<OptionSpecResult>(&numbers);
        trace::<UserDetailsResult>(&numbers);
        trace::<UserResult>(&numbers);
        trace::<PersonalAccessTokenResult>(&numbers);
        trace::<RawPersonalAccessTokenResult>(&numbers);
        trace::<ReceivedMessageResult>(&numbers);
        trace::<ClusterMetadataResult>(&numbers);
        trace::<ConnectionInfoResult>(&numbers);
        trace::<ClientInfoResult>(&numbers);
        trace::<ClientInfoDetailsResult>(&numbers);
        trace::<StatsResult>(&numbers);
        trace::<SnapshotResult>(&numbers);
        trace::<PageResult<StreamResult>>(&numbers);
        trace::<PageResult<PartitionResult>>(&numbers);
        let numbers = numbers.into_inner();
        let listed: BTreeSet<&str> = RESULT_FIELDS.into_iter().collect();
        assert_eq!(numbers.u64, listed);
        assert!(
            numbers.u64.is_disjoint(&numbers.other),
            "a name is a u64 in one form and another number in another: {numbers:?}"
        );
    }

    #[derive(Debug, Default)]
    struct Numbers {
        u64: BTreeSet<&'static str>,
        other: BTreeSet<&'static str>,
    }

    fn trace<T: for<'de> Deserialize<'de>>(numbers: &RefCell<Numbers>) {
        T::deserialize(Tracer { field: "", numbers }).unwrap();
    }

    #[derive(Debug)]
    struct TraceError(String);

    impl fmt::Display for TraceError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(&self.0)
        }
    }

    impl std::error::Error for TraceError {}

    impl de::Error for TraceError {
        fn custom<T: fmt::Display>(message: T) -> Self {
            Self(message.to_string())
        }
    }

    /// A deserializer that makes up one value of each field and records the
    /// name of each number field that it fills.
    #[derive(Clone, Copy)]
    struct Tracer<'a> {
        field: &'static str,
        numbers: &'a RefCell<Numbers>,
    }

    impl Tracer<'_> {
        fn other(&self) {
            self.numbers.borrow_mut().other.insert(self.field);
        }
    }

    impl<'de> de::Deserializer<'de> for Tracer<'_> {
        type Error = TraceError;

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, TraceError> {
            Err(TraceError(format!("{} has no fixed type", self.field)))
        }

        fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            self.numbers.borrow_mut().u64.insert(self.field);
            visitor.visit_u64(0)
        }

        fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            self.other();
            visitor.visit_u32(0)
        }

        fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            self.other();
            visitor.visit_u16(0)
        }

        fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            self.other();
            visitor.visit_u8(0)
        }

        fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            self.other();
            visitor.visit_f64(0.0)
        }

        fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_bool(false)
        }

        fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_str("")
        }

        fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_str("")
        }

        fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_some(self)
        }

        fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_seq(OneItem(Some(self)))
        }

        fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TraceError> {
            visitor.visit_map(OneEntry {
                key: true,
                value: Some(self),
            })
        }

        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _: &'static str,
            fields: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, TraceError> {
            visitor.visit_map(Fields {
                names: fields,
                next: 0,
                numbers: self.numbers,
            })
        }

        serde::forward_to_deserialize_any! {
            i8 i16 i32 i64 i128 u128 f32 char bytes byte_buf unit unit_struct
            newtype_struct tuple tuple_struct enum identifier ignored_any
        }
    }

    struct OneItem<'a>(Option<Tracer<'a>>);

    impl<'de> SeqAccess<'de> for OneItem<'_> {
        type Error = TraceError;

        fn next_element_seed<S: DeserializeSeed<'de>>(
            &mut self,
            seed: S,
        ) -> Result<Option<S::Value>, TraceError> {
            self.0
                .take()
                .map(|tracer| seed.deserialize(tracer))
                .transpose()
        }
    }

    struct OneEntry<'a> {
        key: bool,
        value: Option<Tracer<'a>>,
    }

    impl<'de> MapAccess<'de> for OneEntry<'_> {
        type Error = TraceError;

        fn next_key_seed<S: DeserializeSeed<'de>>(
            &mut self,
            seed: S,
        ) -> Result<Option<S::Value>, TraceError> {
            if !std::mem::take(&mut self.key) {
                return Ok(None);
            }
            let key: StrDeserializer<'_, TraceError> = "key".into_deserializer();
            seed.deserialize(key).map(Some)
        }

        fn next_value_seed<S: DeserializeSeed<'de>>(
            &mut self,
            seed: S,
        ) -> Result<S::Value, TraceError> {
            let tracer = self
                .value
                .take()
                .ok_or_else(|| TraceError("a second map value".to_owned()))?;
            seed.deserialize(tracer)
        }
    }

    struct Fields<'a> {
        names: &'static [&'static str],
        next: usize,
        numbers: &'a RefCell<Numbers>,
    }

    impl<'de> MapAccess<'de> for Fields<'_> {
        type Error = TraceError;

        fn next_key_seed<S: DeserializeSeed<'de>>(
            &mut self,
            seed: S,
        ) -> Result<Option<S::Value>, TraceError> {
            let Some(&field) = self.names.get(self.next) else {
                return Ok(None);
            };
            let key: StrDeserializer<'_, TraceError> = field.into_deserializer();
            seed.deserialize(key).map(Some)
        }

        fn next_value_seed<S: DeserializeSeed<'de>>(
            &mut self,
            seed: S,
        ) -> Result<S::Value, TraceError> {
            let field = self.names[self.next];
            self.next += 1;
            seed.deserialize(Tracer {
                field,
                numbers: self.numbers,
            })
        }
    }
}
