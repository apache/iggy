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

use crate::Identifier;
use crate::IggyMessageView;
use crate::PartitionContext;
use crate::PartitioningKind;
use crate::Validatable;
use crate::error::IggyError;
use crate::types::message::partitioning::Partitioning;
use crate::types::message::{HeaderEntry, RawHeaderEntry, UserHeaders};
use crate::{
    IggyMessage, IggyMessagesBatch, SendMessagesConfirmationResponse, SendMessagesResponse,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use bytes::Bytes;
use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::Formatter;

/// `SendMessages` command is used to send messages to a topic in a stream.
/// It has additional payload:
/// - `stream_id` - unique stream ID (numeric or name).
/// - `topic_id` - unique topic ID (numeric or name).
/// - `partitioning` - to which partition the messages should be sent - either provided by the client or calculated by the server.
/// - `batch` - collection of messages to be sent.
/// - `context` - optional partition context the HTTP send is fenced with.
#[derive(Debug, PartialEq)]
pub struct SendMessages {
    /// Length of stream_id, topic_id, partitioning and messages_count (4 bytes)
    pub metadata_length: u32,
    /// Unique stream ID (numeric or name).
    pub stream_id: Identifier,
    /// Unique topic ID (numeric or name).
    pub topic_id: Identifier,
    /// To which partition the messages should be sent - either provided by the client or calculated by the server.
    pub partitioning: Partitioning,
    /// Messages collection
    pub batch: IggyMessagesBatch,
    /// HTTP only. A send captured under this context is refused once the partition is deleted or
    /// recreated, so a resend never lands in another incarnation. Without one, the server fences
    /// the send with the context current when it receives it.
    pub context: Option<PartitionContext>,
}

impl Default for SendMessages {
    fn default() -> Self {
        SendMessages {
            metadata_length: 0,
            stream_id: Identifier::default(),
            topic_id: Identifier::default(),
            partitioning: Partitioning::default(),
            batch: IggyMessagesBatch::empty(),
            context: None,
        }
    }
}

impl Validatable<IggyError> for SendMessages {
    fn validate(&self) -> Result<(), IggyError> {
        if self.partitioning.value.len() > 255
            || (self.partitioning.kind != PartitioningKind::Balanced
                && self.partitioning.value.is_empty())
        {
            return Err(IggyError::InvalidKeyValueLength);
        }

        self.batch.validate()?;

        Ok(())
    }
}

impl Serialize for SendMessages {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        // In HTTP API, we expose:
        // - partitioning (kind, value)
        // - messages as an array of {id, payload, headers}
        // We don't expose stream_id and topic_id via JSON as they're in URL path

        let messages: Vec<serde_json::Value> = self
            .batch
            .iter()
            .map(|msg_view: IggyMessageView<'_>| {
                // `json!` and `to_value` serialize a copy of a string, so the id, the payload
                // and the raw headers move into the object instead.
                let mut obj = serde_json::Map::new();
                obj.insert("id".to_owned(), message_id_json(msg_view.header().id()));
                obj.insert(
                    "payload".to_owned(),
                    BASE64.encode(msg_view.payload()).into(),
                );

                match msg_view.user_headers_map() {
                    Ok(Some(headers)) => {
                        let entries: Vec<HeaderEntry> = headers
                            .into_iter()
                            .map(|(k, v)| HeaderEntry { key: k, value: v })
                            .collect();
                        obj.insert(
                            "user_headers".to_owned(),
                            serde_json::to_value(&entries).unwrap(),
                        );
                    }
                    _ if msg_view.user_headers().is_some() => {
                        let raw_base64 = BASE64.encode(msg_view.user_headers().unwrap());
                        obj.insert("user_headers".to_owned(), raw_base64.into());
                    }
                    _ => {}
                }

                serde_json::Value::Object(obj)
            })
            .collect();

        let mut state =
            serializer.serialize_struct("SendMessages", 2 + usize::from(self.context.is_some()))?;
        state.serialize_field("partitioning", &self.partitioning)?;
        state.serialize_field("messages", &messages)?;
        // Omitted when absent: a server that predates the field rejects unknown fields.
        if let Some(context) = &self.context {
            state.serialize_field("context", context)?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for SendMessages {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::deserialize_recording(deserializer, &mut None)
    }
}

impl SendMessages {
    /// The error of the typed user header that refused the JSON `body`, `None`
    /// when the body parses or failed on something else. A refused header is
    /// otherwise only a serde error, so the server reads this to answer the
    /// header's own `InvalidHeaderKey` or `InvalidHeaderValue`.
    pub fn refused_user_header(body: &[u8]) -> Option<IggyError> {
        let mut refused = None;
        let parsed = Self::deserialize_recording(
            &mut serde_json::Deserializer::from_slice(body),
            &mut refused,
        );
        parsed.err().and(refused)
    }

    /// Deserializes the HTTP body, keeping in `refused` the error of a typed
    /// user header that the header codec refuses.
    fn deserialize_recording<'de, D>(
        deserializer: D,
        refused: &mut Option<IggyError>,
    ) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        const FIELDS: &[&str] = &["partitioning", "messages", "context"];

        enum Field {
            Partitioning,
            Messages,
            Context,
        }

        impl<'de> Deserialize<'de> for Field {
            fn deserialize<D>(deserializer: D) -> Result<Field, D::Error>
            where
                D: Deserializer<'de>,
            {
                struct FieldVisitor;

                impl Visitor<'_> for FieldVisitor {
                    type Value = Field;

                    fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                        formatter.write_str("`partitioning`, `messages` or `context`")
                    }

                    fn visit_str<E>(self, value: &str) -> Result<Field, E>
                    where
                        E: de::Error,
                    {
                        match value {
                            "partitioning" => Ok(Field::Partitioning),
                            "messages" => Ok(Field::Messages),
                            "context" => Ok(Field::Context),
                            _ => Err(de::Error::unknown_field(value, FIELDS)),
                        }
                    }
                }

                deserializer.deserialize_identifier(FieldVisitor)
            }
        }

        struct SendMessagesVisitor<'a> {
            refused: &'a mut Option<IggyError>,
        }

        impl<'de> Visitor<'de> for SendMessagesVisitor<'_> {
            type Value = SendMessages;

            fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
                formatter.write_str("struct SendMessages")
            }

            fn visit_map<V>(self, mut map: V) -> Result<SendMessages, V::Error>
            where
                V: MapAccess<'de>,
            {
                let mut partitioning = None;
                let mut messages = None;
                let mut context = None;

                while let Some(key) = map.next_key()? {
                    match key {
                        Field::Partitioning => {
                            if partitioning.is_some() {
                                return Err(de::Error::duplicate_field("partitioning"));
                            }
                            partitioning = Some(map.next_value()?);
                        }
                        Field::Context => {
                            if context.is_some() {
                                return Err(de::Error::duplicate_field("context"));
                            }
                            context = Some(map.next_value::<Option<PartitionContext>>()?);
                        }
                        Field::Messages => {
                            if messages.is_some() {
                                return Err(de::Error::duplicate_field("messages"));
                            }

                            let message_data: Vec<serde_json::Value> = map.next_value()?;
                            let mut iggy_messages = Vec::new();

                            for msg in message_data {
                                let id = parse_message_id(msg.get("id")).map_err(|error| {
                                    de::Error::custom(format!("Invalid message ID: {error}"))
                                })?;

                                let payload = msg
                                    .get("payload")
                                    .and_then(|v| v.as_str())
                                    .ok_or_else(|| de::Error::missing_field("payload"))?;
                                let payload_bytes = BASE64
                                    .decode(payload)
                                    .map_err(|_| de::Error::custom("Invalid base64 payload"))?;

                                let (headers_map, raw_headers) =
                                    if let Some(headers) = msg.get("user_headers") {
                                        if headers.is_null() {
                                            (None, None)
                                        } else if let Some(base64_str) = headers.as_str() {
                                            // Raw base64-encoded header bytes (e.g. client-side encrypted)
                                            let raw = BASE64.decode(base64_str).map_err(|e| {
                                                de::Error::custom(format!(
                                                    "Invalid base64 headers: {e}"
                                                ))
                                            })?;
                                            (None, Some(Bytes::from(raw)))
                                        } else {
                                            let map = typed_user_headers(headers, self.refused)?;
                                            (Some(map), None)
                                        }
                                    } else {
                                        (None, None)
                                    };

                                let mut iggy_message = if let Some(headers) = headers_map {
                                    IggyMessage::builder()
                                        .id(id)
                                        .payload(payload_bytes.into())
                                        .user_headers(headers)
                                        .build()
                                        .map_err(|e| {
                                            de::Error::custom(format!(
                                                "Failed to create message with headers: {e}"
                                            ))
                                        })?
                                } else {
                                    IggyMessage::builder()
                                        .id(id)
                                        .payload(payload_bytes.into())
                                        .build()
                                        .map_err(|e| {
                                            de::Error::custom(format!(
                                                "Failed to create message: {e}"
                                            ))
                                        })?
                                };

                                if let Some(raw) = raw_headers {
                                    iggy_message.header.user_headers_length = raw.len() as u32;
                                    iggy_message.user_headers = Some(raw);
                                }

                                iggy_messages.push(iggy_message);
                            }

                            messages = Some(iggy_messages);
                        }
                    }
                }

                let partitioning =
                    partitioning.ok_or_else(|| de::Error::missing_field("partitioning"))?;
                let messages = messages.ok_or_else(|| de::Error::missing_field("messages"))?;

                let batch = IggyMessagesBatch::from(&messages);

                Ok(SendMessages {
                    metadata_length: 0, // this field is used only for TCP/QUIC
                    stream_id: Identifier::default(),
                    topic_id: Identifier::default(),
                    partitioning,
                    batch,
                    context: context.flatten(),
                })
            }
        }

        deserializer.deserialize_struct("SendMessages", FIELDS, SendMessagesVisitor { refused })
    }
}

/// JSON body of a successful `POST .../messages`: one entry per partition the
/// batch landed in. A list rather than a single confirmation, so a
/// multi-partition produce needs no shape change.
///
/// Distinct from the binary `SendMessagesResponse` because wire types stay
/// codec-only and carry no `serde` derives.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessagesConfirmations {
    pub confirmations: Vec<SendMessagesConfirmation>,
}

/// One partition's commit confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendMessagesConfirmation {
    pub stream_id: u32,
    pub topic_id: u32,
    pub partition_id: u32,
    pub base_offset: u64,
}

impl From<SendMessagesResponse> for SendMessagesConfirmations {
    fn from(response: SendMessagesResponse) -> Self {
        Self {
            confirmations: response
                .confirmations
                .into_iter()
                .map(|confirmation| SendMessagesConfirmation {
                    stream_id: confirmation.stream_id,
                    topic_id: confirmation.topic_id,
                    partition_id: confirmation.partition_id,
                    base_offset: confirmation.base_offset,
                })
                .collect(),
        }
    }
}

impl From<SendMessagesConfirmations> for SendMessagesResponse {
    fn from(body: SendMessagesConfirmations) -> Self {
        Self {
            confirmations: body
                .confirmations
                .into_iter()
                .map(|confirmation| SendMessagesConfirmationResponse {
                    stream_id: confirmation.stream_id,
                    topic_id: confirmation.topic_id,
                    partition_id: confirmation.partition_id,
                    base_offset: confirmation.base_offset,
                })
                .collect(),
        }
    }
}

/// The typed `user_headers` of one HTTP message, keeping in `refused` the
/// error of a field the header codec refuses.
fn typed_user_headers<E: de::Error>(
    headers: &serde_json::Value,
    refused: &mut Option<IggyError>,
) -> Result<UserHeaders, E> {
    let entries: Vec<RawHeaderEntry> = serde_json::from_value(headers.clone())
        .map_err(|e| E::custom(format!("Invalid headers format: {e}")))?;
    entries
        .into_iter()
        .map(|entry| {
            let entry = HeaderEntry::try_from(entry).map_err(|error| {
                let message = format!("Invalid headers format: {error}");
                *refused = Some(error);
                E::custom(message)
            })?;
            Ok((entry.key, entry.value))
        })
        .collect()
}

/// `serde_json::Value` holds no integer above 64 bits, so a larger id becomes the decimal text
/// that `parse_message_id` reads.
fn message_id_json(id: u128) -> serde_json::Value {
    u64::try_from(id).map_or_else(|_| id.to_string().into(), serde_json::Value::from)
}

fn parse_message_id(value: Option<&serde_json::Value>) -> Result<u128, String> {
    let value = match value {
        Some(v) => v,
        None => return Ok(0),
    };

    match value {
        serde_json::Value::Number(id) => id
            .as_u64()
            .map(|v| v as u128)
            .ok_or_else(|| "ID must be a positive integer".to_string()),
        serde_json::Value::String(id) => {
            if let Ok(id) = id.parse::<u128>() {
                return Ok(id);
            }

            let hex_str = id.replace('-', "");
            if hex_str.len() == 32 && hex_str.chars().all(|c| c.is_ascii_hexdigit()) {
                u128::from_str_radix(&hex_str, 16)
                    .map_err(|error| format!("Invalid UUID format: {error}"))
            } else {
                Err(format!(
                    "Invalid ID string: '{id}' - must be a decimal number or UUID hex format",
                ))
            }
        }
        _ => Err("ID must be a number or string".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Consumer;
    use crate::store_consumer_offset::StoreConsumerOffset;
    use crate::{HeaderKey, HeaderValue};
    use std::collections::BTreeMap;

    const CONTEXT: PartitionContext = PartitionContext {
        incarnation: 7,
        owner_generation: 3,
        metadata_op: 11,
    };

    fn send_body(context: Option<PartitionContext>) -> serde_json::Value {
        let messages = vec![
            IggyMessage::builder()
                .id(1)
                .payload(Bytes::from_static(b"fenced"))
                .build()
                .unwrap(),
        ];
        serde_json::to_value(SendMessages {
            partitioning: Partitioning::partition_id(2),
            batch: IggyMessagesBatch::from(&messages),
            context,
            ..SendMessages::default()
        })
        .unwrap()
    }

    #[test]
    fn given_context_when_sending_should_use_the_offset_store_shape_and_round_trip() {
        let body = send_body(Some(CONTEXT));
        let offset_store = serde_json::to_value(StoreConsumerOffset {
            consumer: Consumer::default(),
            partition_id: Some(2),
            offset: 0,
            context: Some(CONTEXT),
        })
        .unwrap();

        assert_eq!(body["context"], offset_store["context"]);
        let command: SendMessages = serde_json::from_value(body).unwrap();
        assert_eq!(command.context, Some(CONTEXT));
    }

    /// A server that predates the field rejects unknown fields, and one that has it captures the
    /// current context for a body without one.
    #[test]
    fn given_no_context_when_sending_should_omit_the_field_and_decode_as_none() {
        let body = send_body(None);
        assert!(body.get("context").is_none(), "{body}");

        let mut explicit_null = body.clone();
        explicit_null["context"] = serde_json::Value::Null;
        for body in [body, explicit_null] {
            let command: SendMessages = serde_json::from_value(body).unwrap();
            assert_eq!(command.context, None);
        }
    }

    #[test]
    fn given_message_ids_of_any_size_when_sending_should_write_the_ones_above_64_bits_as_text() {
        let ids = [1, u128::from(u64::MAX), u128::from(u64::MAX) + 1, u128::MAX];
        let messages: Vec<IggyMessage> = ids
            .iter()
            .map(|&id| {
                IggyMessage::builder()
                    .id(id)
                    .payload(Bytes::from_static(b"identified"))
                    .build()
                    .unwrap()
            })
            .collect();

        let body = serde_json::to_value(SendMessages {
            batch: IggyMessagesBatch::from(&messages),
            ..SendMessages::default()
        })
        .unwrap();

        let written: Vec<&serde_json::Value> = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| &message["id"])
            .collect();
        assert_eq!(
            written,
            [
                &serde_json::json!(1),
                &serde_json::json!(u64::MAX),
                &serde_json::json!("18446744073709551616"),
                &serde_json::json!("340282366920938463463374607431768211455"),
            ]
        );
        let command: SendMessages = serde_json::from_value(body).unwrap();
        let read: Vec<u128> = command
            .batch
            .iter()
            .map(|message| message.header().id())
            .collect();
        assert_eq!(read, ids);
    }

    #[test]
    fn given_a_message_with_headers_when_sending_should_write_every_field_and_read_it_back() {
        let headers = BTreeMap::from([(
            HeaderKey::try_from("content-type").unwrap(),
            HeaderValue::try_from("text/plain").unwrap(),
        )]);
        let message = IggyMessage::builder()
            .id(u128::MAX)
            .payload(Bytes::from_static(b"headed"))
            .user_headers(headers.clone())
            .build()
            .unwrap();

        let body = serde_json::to_value(SendMessages {
            batch: IggyMessagesBatch::from(std::slice::from_ref(&message)),
            ..SendMessages::default()
        })
        .unwrap();

        let written = &body["messages"][0];
        assert_eq!(written["id"], "340282366920938463463374607431768211455");
        assert_eq!(written["payload"], BASE64.encode(b"headed"));
        assert_eq!(written["user_headers"].as_array().map(Vec::len), Some(1));
        let command: SendMessages = serde_json::from_value(body).unwrap();
        let read = command.batch.iter().next().unwrap();
        assert_eq!(read.payload(), b"headed");
        assert_eq!(read.user_headers_map().unwrap(), Some(headers));
    }

    #[test]
    fn deserialize_send_messages_with_invalid_uuid_fails() {
        let json_data = serde_json::json!({
            "partitioning": {
                "kind": "balanced",
                "value": ""
            },
            "messages": [{
                "id": "114514-invalid-uuid-1919810",
                "payload": "SGVsbG8gSWdneSE=",
                "user_headers": [{
                    "key": "content-type",
                    "value": "text/plain"
                }]
            }]
        });

        assert!(serde_json::from_value::<SendMessages>(json_data).is_err());
    }

    #[test]
    fn key_of_type_balanced_should_have_empty_value() {
        let key = Partitioning::balanced();
        assert_eq!(key.kind, PartitioningKind::Balanced);
        assert_eq!(key.length, 0);
        assert!(key.value.is_empty());
        assert_eq!(
            PartitioningKind::from_code(1).unwrap(),
            PartitioningKind::Balanced
        );
    }

    #[test]
    fn key_of_type_partition_should_have_value_of_const_length_4() {
        let partition_id = 1234u32;
        let key = Partitioning::partition_id(partition_id);
        assert_eq!(key.kind, PartitioningKind::PartitionId);
        assert_eq!(key.length, 4);
        assert_eq!(key.value, partition_id.to_le_bytes());
        assert_eq!(
            PartitioningKind::from_code(2).unwrap(),
            PartitioningKind::PartitionId
        );
    }

    #[test]
    fn key_of_type_messages_key_should_have_value_of_dynamic_length() {
        let messages_key = "hello world";
        let key = Partitioning::messages_key_str(messages_key).unwrap();
        assert_eq!(key.kind, PartitioningKind::MessagesKey);
        assert_eq!(key.length, messages_key.len() as u8);
        assert_eq!(key.value, messages_key.as_bytes());
        assert_eq!(
            PartitioningKind::from_code(3).unwrap(),
            PartitioningKind::MessagesKey
        );
    }

    #[test]
    fn key_of_type_messages_key_that_has_length_0_should_fail() {
        let messages_key = "";
        let key = Partitioning::messages_key_str(messages_key);
        assert!(key.is_err());
    }

    #[test]
    fn key_of_type_messages_key_that_has_length_greater_than_255_should_fail() {
        let messages_key = "a".repeat(256);
        let key = Partitioning::messages_key_str(&messages_key);
        assert!(key.is_err());
    }

    #[test]
    fn parse_message_id_from_number() {
        let value = serde_json::json!(12345);
        let id = parse_message_id(Some(&value)).unwrap();
        assert_eq!(id, 12345u128);
    }

    #[test]
    fn parse_message_id_from_large_number_string() {
        let value = serde_json::json!("340282366920938463463374607431768211455");
        let id = parse_message_id(Some(&value)).unwrap();
        assert_eq!(id, 340282366920938463463374607431768211455u128);
    }

    #[test]
    fn parse_message_id_from_uuid_with_dashes() {
        let value = serde_json::json!("af362865-042c-4000-0000-000000000000");
        let id = parse_message_id(Some(&value)).unwrap();
        assert_eq!(id, 0xaf362865042c40000000000000000000u128);
    }

    #[test]
    fn parse_message_id_from_uuid_without_dashes() {
        let value = serde_json::json!("af362865042c40000000000000000000");
        let id = parse_message_id(Some(&value)).unwrap();
        assert_eq!(id, 0xaf362865042c40000000000000000000u128);
    }

    #[test]
    fn parse_message_id_defaults_to_zero_when_missing() {
        let id = parse_message_id(None).unwrap();
        assert_eq!(id, 0u128);
    }

    #[test]
    fn parse_message_id_rejects_invalid_string() {
        let value = serde_json::json!("not-a-valid-id");
        let result = parse_message_id(Some(&value));
        assert!(result.is_err());
    }

    fn send(headers: serde_json::Value) -> Result<SendMessages, serde_json::Error> {
        serde_json::from_value(serde_json::json!({
            "partitioning": { "kind": "balanced", "value": "" },
            "messages": [{ "id": 1, "payload": "aGVsbG8=", "user_headers": headers }]
        }))
    }

    #[test]
    fn given_an_absent_null_or_non_string_payload_when_parsed_should_refuse_the_message() {
        for message in [
            serde_json::json!({ "id": 1 }),
            serde_json::json!({ "id": 1, "payload": null }),
            serde_json::json!({ "id": 1, "payload": 7 }),
        ] {
            let parsed: Result<SendMessages, _> = serde_json::from_value(serde_json::json!({
                "partitioning": { "kind": "balanced", "value": "" },
                "messages": [message]
            }));
            let error = parsed.expect_err("a message without a string payload must be refused");
            assert!(
                error.to_string().contains("missing field `payload`"),
                "{message} was refused with {error}"
            );
        }
    }

    #[test]
    fn given_empty_payload_when_parsed_at_the_http_boundary_should_keep_it_empty() {
        let command: SendMessages = serde_json::from_value(serde_json::json!({
            "partitioning": { "kind": "balanced", "value": "" },
            "messages": [
                { "id": 1, "payload": "" },
                {
                    "id": 2,
                    "payload": "",
                    "user_headers": [{
                        "key":   { "kind": "string", "value": "a2V5" },
                        "value": { "kind": "string", "value": "dmFs" }
                    }]
                }
            ]
        }))
        .expect("an empty payload is valid");

        assert_eq!(command.batch.count(), 2);
        for message in command.batch.iter() {
            assert!(message.payload().is_empty());
            assert_eq!(message.header().payload_length(), 0);
        }
        let with_headers = command.batch.get(1).unwrap();
        let expected = BTreeMap::from([(
            HeaderKey::try_from("key").unwrap(),
            HeaderValue::try_from("val").unwrap(),
        )]);
        assert_eq!(with_headers.user_headers_map().unwrap(), Some(expected));
    }

    #[test]
    fn typed_header_with_valid_headers_is_accepted_at_the_http_boundary() {
        let parsed = send(serde_json::json!([{
            "key":   { "kind": "string", "value": "a2V5" },
            "value": { "kind": "string", "value": "dmFs" }
        }]));
        assert!(parsed.is_ok());
    }

    #[test]
    fn typed_header_with_wrong_size_value_is_rejected_at_the_http_boundary() {
        let parsed = send(serde_json::json!([{
            "key":   { "kind": "string", "value": "a2V5" },
            "value": { "kind": "int32",  "value": "AQ==" }
        }]));
        assert!(parsed.is_err());
    }

    #[test]
    fn typed_header_with_empty_value_is_rejected_at_the_http_boundary() {
        let parsed = send(serde_json::json!([
            { "key": { "kind": "string", "value": "b2s=" }, "value": { "kind": "string", "value": "dmFs" } },
            { "key": { "kind": "string", "value": "a2V5" }, "value": { "kind": "raw", "value": "" } }
        ]));
        assert!(parsed.is_err());
    }

    #[test]
    fn typed_header_with_wrong_size_key_is_rejected_at_the_http_boundary() {
        let parsed = send(serde_json::json!([{
            "key":   { "kind": "int32", "value": "AQ==" },
            "value": { "kind": "string", "value": "dmFs" }
        }]));
        assert!(parsed.is_err());
    }

    #[test]
    fn typed_header_with_empty_key_is_rejected_at_the_http_boundary() {
        let parsed = send(serde_json::json!([{
            "key":   { "kind": "string", "value": "" },
            "value": { "kind": "string", "value": "dmFs" }
        }]));
        assert!(parsed.is_err());
    }

    #[test]
    fn typed_header_with_oversized_fields_is_rejected_at_the_http_boundary() {
        let oversized = BASE64.encode([0u8; 256]);
        let parsed_key = send(serde_json::json!([{
            "key":   { "kind": "string", "value": oversized },
            "value": { "kind": "string", "value": "dmFs" }
        }]));
        assert!(parsed_key.is_err());

        let parsed_val = send(serde_json::json!([{
            "key":   { "kind": "string", "value": "a2V5" },
            "value": { "kind": "string", "value": oversized }
        }]));
        assert!(parsed_val.is_err());
    }

    fn body(payload: &str, headers: serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "partitioning": { "kind": "balanced", "value": "" },
            "messages": [
                { "id": 1, "payload": "aGVsbG8=" },
                { "id": 2, "payload": payload, "user_headers": headers }
            ]
        }))
        .unwrap()
    }

    #[test]
    fn refused_user_header_names_the_error_of_the_refused_field() {
        let wrong_size_key = body(
            "aGVsbG8=",
            serde_json::json!([{
                "key":   { "kind": "int32",  "value": "AQ==" },
                "value": { "kind": "string", "value": "dmFs" }
            }]),
        );
        assert_eq!(
            SendMessages::refused_user_header(&wrong_size_key),
            Some(IggyError::InvalidHeaderKey)
        );

        let empty_value = body(
            "aGVsbG8=",
            serde_json::json!([
                { "key": { "kind": "string", "value": "b2s=" }, "value": { "kind": "string", "value": "dmFs" } },
                { "key": { "kind": "string", "value": "a2V5" }, "value": { "kind": "raw", "value": "" } }
            ]),
        );
        assert_eq!(
            SendMessages::refused_user_header(&empty_value),
            Some(IggyError::InvalidHeaderValue)
        );
    }

    #[test]
    fn refused_user_header_is_none_when_no_header_refused_the_body() {
        let valid_header = serde_json::json!([{
            "key":   { "kind": "string", "value": "a2V5" },
            "value": { "kind": "int32",  "value": "AQAAAA==" }
        }]);
        assert_eq!(
            SendMessages::refused_user_header(&body("aGVsbG8=", valid_header.clone())),
            None
        );
        assert_eq!(
            SendMessages::refused_user_header(&body("not base64!", valid_header)),
            None
        );
        let missing_kind = serde_json::json!([{
            "key":   { "value": "a2V5" },
            "value": { "kind": "string", "value": "dmFs" }
        }]);
        assert_eq!(
            SendMessages::refused_user_header(&body("aGVsbG8=", missing_kind)),
            None
        );
    }
}
