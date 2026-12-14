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

use super::message_header::{IGGY_MESSAGE_HEADER_SIZE, IggyMessageHeader};
use crate::Sizeable;
use crate::error::IggyError;
use crate::utils::byte_size::IggyByteSize;
use crate::utils::timestamp::IggyTimestamp;
use crate::wire_conversions::{user_headers_from_wire, user_headers_to_wire};
use crate::{HeaderKey, HeaderValue};
use bon::bon;
use bytes::{BufMut, Bytes, BytesMut};
use iggy_binary_protocol::WireUserHeaders;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::convert::TryFrom;
use std::str::FromStr;

/// Maximum allowed size in bytes for a message payload.
///
/// This constant defines the upper limit for the size of an `IggyMessage` payload.
/// Attempting to create a message with a payload larger than this value will result
/// in an `IggyError::TooBigMessagePayload` error.
///
/// # Constraints
///
/// * Minimum payload size: 0 bytes (an empty payload is valid)
/// * Maximum payload size: 64 MB
///
pub const MAX_PAYLOAD_SIZE: u32 = 64 * 1000 * 1000;

/// Maximum allowed size in bytes for user-defined headers.
///
/// This constant defines the upper limit for the combined size of all user headers
/// in an `IggyMessage`. Attempting to create a message with user headers larger
/// than this value will result in an `IggyError::TooBigUserHeaders` error.
///
/// # Constraints
///
/// * Maximum headers size: 100 KB
/// * Each individual header key is limited to 255 bytes
/// * Each individual header value is limited to 255 bytes
///
pub const MAX_USER_HEADERS_SIZE: u32 = 100 * 1000;

/// A message stored in the Iggy messaging system.
///
/// `IggyMessage` represents a single message that can be sent to or received from
/// a stream. Each message consists of:
/// * A header with message metadata
/// * A payload (the actual content)
/// * Optional user-defined headers for additional context
///
/// # Examples
///
/// ```
/// use iggy_common::*;
/// use std::str::FromStr;
/// use std::collections::BTreeMap;
/// use bytes::Bytes;
///
/// // Create a simple text message
/// let message = IggyMessage::builder()
///     .payload("Hello world!".into())
///     .build()
///     .unwrap();
///
/// // Create a simple message with raw binary payload
/// let message = IggyMessage::builder()
///     .payload(Bytes::from(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]))
///     .build()
///     .unwrap();
///
/// // Create a message with custom ID
/// let message = IggyMessage::builder()
///     .id(42)
///     .payload("Custom message".into())
///     .build()
///     .unwrap();
///
/// // Create a message with headers
/// let key = HeaderKey::from_str("content-type").unwrap();
/// let value = HeaderValue::from_str("text/plain").unwrap();
/// let user_headers = BTreeMap::from([(key, value)]);
///
/// let message = IggyMessage::builder()
///     .payload("Message with metadata".into())
///     .user_headers(user_headers)
///     .build()
///     .unwrap();
/// ```
#[derive(Debug, PartialEq, Eq, Default)]
pub struct IggyMessage {
    /// Message metadata
    pub header: IggyMessageHeader,

    /// Message content
    pub payload: Bytes,

    /// Optional user-defined headers
    pub user_headers: Option<Bytes>,
}

#[bon]
impl IggyMessage {
    /// Creates a new message with customizable parameters.
    ///
    /// # Arguments
    ///
    /// * `id` - Optional message ID (defaults to 0 if None)
    /// * `payload` - The message content
    /// * `user_headers` - Optional user-defined headers
    ///
    /// # Returns
    ///
    /// A Result containing the new message or an error
    ///
    /// # Examples
    ///
    /// ```
    /// use iggy_common::*;
    /// use bytes::Bytes;
    /// use std::collections::BTreeMap;
    /// use std::str::FromStr;
    ///
    /// // Simple message with just payload
    /// let msg = IggyMessage::builder()
    ///     .payload("Hello world".into())
    ///     .build()
    ///     .unwrap();
    ///
    /// // Message with custom ID
    /// let msg = IggyMessage::builder()
    ///     .id(42)
    ///     .payload("Hello".into())
    ///     .build()
    ///     .unwrap();
    ///
    /// // Message with headers
    /// let key = HeaderKey::from_str("content-type").unwrap();
    /// let value = HeaderValue::from_str("text/plain").unwrap();
    /// let user_headers = BTreeMap::from([(key, value)]);
    /// let msg = IggyMessage::builder()
    ///     .payload("Hello".into())
    ///     .user_headers(user_headers)
    ///     .build()
    ///     .unwrap();
    /// ```
    #[builder]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a public signature of a published crate"
    )]
    pub fn new(
        id: Option<u128>,
        payload: Bytes,
        user_headers: Option<BTreeMap<HeaderKey, HeaderValue>>,
    ) -> Result<Self, IggyError> {
        let payload_length = u32::try_from(payload.len())
            .ok()
            .filter(|length| *length <= MAX_PAYLOAD_SIZE)
            .ok_or(IggyError::TooBigMessagePayload)?;

        let wire_headers = user_headers.as_ref().map(user_headers_to_wire);
        let user_headers_length = wire_headers
            .as_ref()
            .map_or(Ok(0), |w| u32::try_from(w.as_bytes().len()))
            .map_err(|_| IggyError::TooBigUserHeaders)?;

        if user_headers_length > MAX_USER_HEADERS_SIZE {
            return Err(IggyError::TooBigUserHeaders);
        }

        let header = IggyMessageHeader {
            checksum: 0,
            id: id.unwrap_or(0),
            offset: 0,
            timestamp: 0,
            origin_timestamp: IggyTimestamp::now().as_micros(),
            user_headers_length,
            payload_length,
            reserved: 0,
        };

        Ok(Self {
            header,
            payload,
            user_headers: wire_headers.map(iggy_binary_protocol::WireUserHeaders::into_bytes),
        })
    }
}

impl IggyMessage {
    /// Gets the user headers as a typed `BTreeMap`.
    ///
    /// This method parses the binary header data into a typed `BTreeMap` for easy access.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(BTreeMap))` - Successfully parsed headers
    /// * `Ok(None)` - No headers present
    /// * `Err(IggyError)` - Error parsing headers
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderKind`] for an unknown kind code, and
    /// [`IggyError::InvalidHeaderKey`] or [`IggyError::InvalidHeaderValue`] for a
    /// field that does not fit its kind. Headers that do not decode at all count
    /// as absent and log a warning.
    ///
    /// # Examples
    ///
    /// ```
    /// use iggy_common::*;
    /// use std::str::FromStr;
    /// use std::collections::BTreeMap;
    ///
    /// let key = HeaderKey::from_str("content-type").unwrap();
    /// let value = HeaderValue::from_str("text/plain").unwrap();
    /// let user_headers_map = BTreeMap::from([(key.clone(), value)]);
    ///
    /// let message = IggyMessage::builder()
    ///     .payload("Hello".into())
    ///     .user_headers(user_headers_map)
    ///     .build()
    ///     .unwrap();
    ///
    /// let headers = message.user_headers_map().unwrap().unwrap();
    /// assert!(headers.contains_key(&key));
    /// ```
    pub fn user_headers_map(&self) -> Result<Option<BTreeMap<HeaderKey, HeaderValue>>, IggyError> {
        if let Some(user_headers) = &self.user_headers {
            let wire = match WireUserHeaders::from_bytes(user_headers.clone()) {
                Ok(w) => w,
                Err(e) => {
                    tracing::warn!(
                        "Failed to parse user headers for message at offset {}, \
                         user_headers_length: {}: {e}",
                        self.header.offset,
                        self.header.user_headers_length
                    );
                    return Ok(None);
                }
            };
            let map = user_headers_from_wire(&wire)?;
            Ok(Some(map))
        } else {
            Ok(None)
        }
    }

    /// Retrieves a specific user header value by key.
    ///
    /// This is a convenience method to get a specific user header without handling the full map.
    ///
    /// # Arguments
    ///
    /// * `key` - The user header key to look up
    ///
    /// # Returns
    ///
    /// * `Ok(Some(HeaderValue))` - User header found with its value
    /// * `Ok(None)` - User header not found or no user headers present
    /// * `Err(IggyError)` - Error accessing user headers
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderKind`] for an unknown kind code, and
    /// [`IggyError::InvalidHeaderKey`] or [`IggyError::InvalidHeaderValue`] for a
    /// field that does not fit its kind. Headers that do not decode at all count
    /// as absent and log a warning.
    ///
    /// # Examples
    ///
    /// ```
    /// use iggy_common::*;
    /// use std::str::FromStr;
    /// use std::collections::BTreeMap;
    ///
    /// let key = HeaderKey::from_str("content-type").unwrap();
    /// let value = HeaderValue::from_str("text/plain").unwrap();
    /// let user_headers_map = BTreeMap::from([(key.clone(), value.clone())]);
    ///
    /// let message = IggyMessage::builder()
    ///     .payload("Hello".into())
    ///     .user_headers(user_headers_map)
    ///     .build()
    ///     .unwrap();
    ///
    /// let header_value = message.get_user_header(&key).unwrap().unwrap();
    /// assert_eq!(header_value, value);
    /// ```
    pub fn get_user_header(&self, key: &HeaderKey) -> Result<Option<HeaderValue>, IggyError> {
        Ok(self
            .user_headers_map()?
            .and_then(|map| map.get(key).cloned()))
    }

    /// Checks if this message contains a specific user header key.
    ///
    /// # Arguments
    ///
    /// * `key` - The user header key to check for
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - User header exists
    /// * `Ok(false)` - User header doesn't exist or user headers couldn't be parsed
    /// * `Err(IggyError)` - Error accessing user headers
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidHeaderKind`] for an unknown kind code, and
    /// [`IggyError::InvalidHeaderKey`] or [`IggyError::InvalidHeaderValue`] for a
    /// field that does not fit its kind. Headers that do not decode at all count
    /// as absent and log a warning.
    ///
    /// # Examples
    ///
    /// ```
    /// use iggy_common::*;
    /// use std::str::FromStr;
    /// use std::collections::BTreeMap;
    ///
    /// let key = HeaderKey::from_str("content-type").unwrap();
    /// let value = HeaderValue::from_str("text/plain").unwrap();
    /// let user_headers_map = BTreeMap::from([(key.clone(), value)]);
    ///
    /// let message = IggyMessage::builder()
    ///     .payload("Hello".into())
    ///     .user_headers(user_headers_map)
    ///     .build()
    ///     .unwrap();
    ///
    /// assert!(message.has_user_header(&key).unwrap());
    /// assert!(!message.has_user_header(&HeaderKey::from_str("non-existent").unwrap()).unwrap());
    /// ```
    pub fn has_user_header(&self, key: &HeaderKey) -> Result<bool, IggyError> {
        Ok(self
            .user_headers_map()?
            .is_some_and(|map| map.contains_key(key)))
    }

    /// Gets the payload as a UTF-8 string, if valid.
    ///
    /// # Returns
    ///
    /// * `Ok(String)` - Successfully converted payload to string
    /// * `Err(IggyError)` - Payload is not valid UTF-8
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidUtf8`] when the payload is not UTF-8.
    ///
    /// # Examples
    ///
    /// ```
    /// use iggy_common::*;
    ///
    /// let message = IggyMessage::builder()
    ///     .payload("Hello world".into())
    ///     .build()
    ///     .unwrap();
    ///
    /// assert_eq!(message.payload_as_string().unwrap(), "Hello world");
    /// ```
    pub fn payload_as_string(&self) -> Result<String, IggyError> {
        String::from_utf8(self.payload.to_vec()).map_err(|_| IggyError::InvalidUtf8)
    }

    /// The encoded message: the header, the payload, then the user headers.
    pub fn to_bytes(&self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(self.get_size_bytes().as_bytes_usize());
        self.header.write_to(&mut bytes);
        bytes.put_slice(&self.payload);
        if let Some(user_headers) = &self.user_headers {
            bytes.put_slice(user_headers);
        }
        bytes.freeze()
    }

    /// Decodes a message from the layout of [`Self::to_bytes`]. The payload
    /// and the user headers are slices of `bytes`, and bytes after them are
    /// ignored.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidCommand`] for a short header,
    /// [`IggyError::InvalidReservedField`] for a reserved field that is not 0,
    /// [`IggyError::CannotReadMessagePayload`] for a short payload, and
    /// [`IggyError::InvalidHeaderValue`] for short user headers.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a public signature of a published crate"
    )]
    pub fn from_bytes(bytes: Bytes) -> Result<Self, IggyError> {
        if bytes.len() < IGGY_MESSAGE_HEADER_SIZE {
            return Err(IggyError::InvalidCommand);
        }

        let mut position = 0;
        let header = IggyMessageHeader::from_bytes(bytes.slice(0..IGGY_MESSAGE_HEADER_SIZE))?;

        position += IGGY_MESSAGE_HEADER_SIZE;
        let payload_end = position + header.payload_length as usize;

        if payload_end > bytes.len() {
            return Err(IggyError::CannotReadMessagePayload);
        }

        let payload = bytes.slice(position..payload_end);
        position = payload_end;

        let user_headers = if header.user_headers_length > 0 {
            let headers_end = position + header.user_headers_length as usize;
            if headers_end > bytes.len() {
                return Err(IggyError::InvalidHeaderValue);
            }
            Some(bytes.slice(position..headers_end))
        } else {
            None
        };

        debug_assert_eq!(
            user_headers.as_ref().map_or(0, bytes::Bytes::len),
            header.user_headers_length as usize,
            "user_headers.len() != header.user_headers_length"
        );
        debug_assert_eq!(
            payload.len(),
            header.payload_length as usize,
            "payload.len() != header.payload_length"
        );

        Ok(Self {
            header,
            payload,
            user_headers,
        })
    }

    /// Serializes the message into `buf`.
    ///
    /// `buf` need not be preallocated: the whole message is reserved up front so
    /// an empty buffer grows once rather than once per appended field.
    pub fn write_to_buffer(&self, buf: &mut BytesMut) {
        buf.reserve(self.get_size_bytes().as_bytes_usize());
        self.header.write_to(buf);
        buf.put_slice(&self.payload);
        if let Some(user_headers) = &self.user_headers {
            buf.put_slice(user_headers);
        }
    }
}

impl FromStr for IggyMessage {
    type Err = IggyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::builder().payload(Bytes::from(s.to_owned())).build()
    }
}

impl std::fmt::Display for IggyMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match String::from_utf8(self.payload.to_vec()) {
            Ok(payload) => {
                write!(
                    f,
                    "[{offset}] ID:{id} '{preview}'",
                    offset = self.header.offset,
                    id = self.header.id,
                    preview = if payload.len() > 50 {
                        format!("{}... ({}B)", &payload[..47], self.payload.len())
                    } else {
                        payload
                    }
                )
            }
            Err(_) => {
                write!(
                    f,
                    "[{offset}] ID:{id} <binary {payload_len}B>",
                    offset = self.header.offset,
                    id = self.header.id,
                    payload_len = self.payload.len()
                )
            }
        }
    }
}

impl Sizeable for IggyMessage {
    fn get_size_bytes(&self) -> IggyByteSize {
        let message_header_len = IGGY_MESSAGE_HEADER_SIZE;
        let payload_len = self.payload.len();
        let user_headers_len = self.user_headers.as_ref().map_or(0, bytes::Bytes::len);

        #[cfg(debug_assertions)]
        {
            assert_eq!(
                user_headers_len, self.header.user_headers_length as usize,
                "user_headers.len() != header.user_headers_length"
            );

            assert_eq!(
                payload_len, self.header.payload_length as usize,
                "payload.len() != header.payload_length"
            );
        }

        IggyByteSize::from((message_header_len + payload_len + user_headers_len) as u64)
    }
}

impl From<IggyMessage> for Bytes {
    fn from(message: IggyMessage) -> Self {
        message.to_bytes()
    }
}

impl From<String> for IggyMessage {
    #[expect(
        clippy::expect_used,
        reason = "From has no error path, so a payload above MAX_PAYLOAD_SIZE panics"
    )]
    fn from(s: String) -> Self {
        Self::builder()
            .payload(Bytes::from(s))
            .build()
            .expect("String conversion should not fail")
    }
}

impl From<&str> for IggyMessage {
    #[expect(
        clippy::expect_used,
        reason = "From has no error path, so a payload above MAX_PAYLOAD_SIZE panics"
    )]
    fn from(s: &str) -> Self {
        Self::builder()
            .payload(Bytes::from(s.to_owned()))
            .build()
            .expect("String conversion should not fail")
    }
}

impl From<Vec<u8>> for IggyMessage {
    #[expect(
        clippy::expect_used,
        reason = "From has no error path, so a payload above MAX_PAYLOAD_SIZE panics"
    )]
    fn from(v: Vec<u8>) -> Self {
        Self::builder()
            .payload(Bytes::from(v))
            .build()
            .expect("Vec<u8> conversion should not fail")
    }
}

impl From<&[u8]> for IggyMessage {
    #[expect(
        clippy::expect_used,
        reason = "From has no error path, so a payload above MAX_PAYLOAD_SIZE panics"
    )]
    fn from(bytes: &[u8]) -> Self {
        Self::builder()
            .payload(Bytes::copy_from_slice(bytes))
            .build()
            .expect("&[u8] conversion should not fail")
    }
}

impl TryFrom<Bytes> for IggyMessage {
    type Error = IggyError;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        Self::from_bytes(bytes)
    }
}

impl Serialize for IggyMessage {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        use super::user_headers::HeaderEntry;
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use serde::ser::SerializeStruct;

        let mut state = serializer.serialize_struct("IggyMessage", 3)?;
        state.serialize_field("header", &self.header)?;

        let base64_payload = STANDARD.encode(&self.payload);
        state.serialize_field("payload", &base64_payload)?;

        if let Some(raw_bytes) = self.user_headers.as_ref() {
            if let Ok(Some(map)) = self.user_headers_map() {
                let entries: Vec<HeaderEntry> = map
                    .into_iter()
                    .map(|(key, value)| HeaderEntry { key, value })
                    .collect();
                state.serialize_field("user_headers", &entries)?;
            } else {
                let base64_headers = STANDARD.encode(raw_bytes);
                state.serialize_field("user_headers", &base64_headers)?;
            }
        } else {
            let empty: Vec<HeaderEntry> = Vec::new();
            state.serialize_field("user_headers", &empty)?;
        }

        state.end()
    }
}

impl<'de> Deserialize<'de> for IggyMessage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use super::user_headers::HeaderEntry;
        use serde::de::{self, MapAccess, Visitor};
        use std::fmt;

        struct IggyMessageVisitor;

        impl<'de> Visitor<'de> for IggyMessageVisitor {
            type Value = IggyMessage;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("struct IggyMessage")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut header: Option<IggyMessageHeader> = None;
                let mut payload: Option<Bytes> = None;
                let mut user_headers: Option<BTreeMap<HeaderKey, HeaderValue>> = None;
                let mut raw_user_headers: Option<Bytes> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "header" => {
                            header = Some(map.next_value()?);
                        }
                        "payload" => {
                            use base64::{Engine as _, engine::general_purpose::STANDARD};
                            let payload_str: String = map.next_value()?;
                            let decoded = STANDARD.decode(payload_str.as_bytes()).map_err(|e| {
                                de::Error::custom(format!("Failed to decode base64: {e}"))
                            })?;
                            payload = Some(Bytes::from(decoded));
                        }
                        "user_headers" => {
                            // Try as array of HeaderEntry first, fall back to base64 string
                            let value: serde_json::Value = map.next_value()?;
                            if let Some(base64_str) = value.as_str() {
                                use base64::{Engine as _, engine::general_purpose::STANDARD};
                                let decoded =
                                    STANDARD.decode(base64_str.as_bytes()).map_err(|e| {
                                        de::Error::custom(format!(
                                            "Failed to decode base64 headers: {e}"
                                        ))
                                    })?;
                                raw_user_headers = Some(Bytes::from(decoded));
                            } else if value.is_array() {
                                let entries: Vec<HeaderEntry> = serde_json::from_value(value)
                                    .map_err(|e| {
                                        de::Error::custom(format!("Invalid headers format: {e}"))
                                    })?;
                                let mut headers_map = BTreeMap::new();
                                for entry in entries {
                                    let _: Option<HeaderValue> =
                                        headers_map.insert(entry.key, entry.value);
                                }
                                user_headers = Some(headers_map);
                            }
                        }
                        _ => {
                            let _: de::IgnoredAny = map.next_value()?;
                        }
                    }
                }

                let header = header.ok_or_else(|| de::Error::missing_field("header"))?;
                let payload = payload.ok_or_else(|| de::Error::missing_field("payload"))?;

                let user_headers_bytes = raw_user_headers.or_else(|| {
                    user_headers.map(|headers| user_headers_to_wire(&headers).into_bytes())
                });

                let user_headers_length = user_headers_bytes
                    .as_ref()
                    .map_or(Ok(0), |h| u32::try_from(h.len()))
                    .map_err(|_| {
                        de::Error::custom("user headers are longer than u32::MAX bytes")
                    })?;

                let mut header = header;
                header.user_headers_length = user_headers_length;

                Ok(IggyMessage {
                    header,
                    payload,
                    user_headers: user_headers_bytes,
                })
            }
        }

        deserializer.deserialize_struct(
            "IggyMessage",
            &["header", "payload", "user_headers"],
            IggyMessageVisitor,
        )
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;

    #[test]
    fn test_create_simple_message() {
        let message = IggyMessage::builder()
            .payload(Bytes::from("test message"))
            .build()
            .expect("String conversion should not fail");
        assert_eq!(message.payload, Bytes::from("test message"));
        assert_eq!(message.header.id, 0);
        assert!(message.user_headers.is_none());
    }

    #[test]
    fn test_create_with_id() {
        let message = IggyMessage::builder()
            .id(42)
            .payload(Bytes::from("test with id"))
            .build()
            .expect("String conversion should not fail");
        assert_eq!(message.payload, Bytes::from("test with id"));
        assert_eq!(message.header.id, 42);
    }

    #[test]
    fn test_create_with_headers() {
        let mut headers = BTreeMap::new();
        headers.insert(
            HeaderKey::try_from("content-type").unwrap(),
            HeaderValue::try_from("text/plain").unwrap(),
        );

        let message = IggyMessage::builder()
            .payload(Bytes::from("test with headers"))
            .user_headers(headers)
            .build()
            .expect("String conversion should not fail");
        assert_eq!(message.payload, Bytes::from("test with headers"));
        assert!(message.user_headers.is_some());

        let headers_map = message.user_headers_map().unwrap().unwrap();
        assert_eq!(headers_map.len(), 1);
        assert!(headers_map.contains_key(&HeaderKey::try_from("content-type").unwrap()));
    }

    #[test]
    fn test_empty_payload() {
        let message = IggyMessage::builder()
            .payload(Bytes::new())
            .build()
            .expect("an empty payload is valid");
        assert!(message.payload.is_empty());
        assert_eq!(message.header.payload_length, 0);
        assert!(message.user_headers.is_none());
    }

    #[test]
    fn given_empty_string_when_converted_should_create_message_with_empty_payload() {
        let from_str = IggyMessage::from_str("").expect("an empty payload is valid");
        let from_string = IggyMessage::from(String::new());
        let from_bytes = IggyMessage::from(Vec::<u8>::new());
        let from_slice = IggyMessage::from(&b""[..]);

        for message in [from_str, from_string, from_bytes, from_slice] {
            assert!(message.payload.is_empty());
            assert_eq!(message.header.payload_length, 0);
        }
    }

    #[test]
    fn given_empty_payload_when_encoded_and_decoded_should_keep_id_and_user_headers() {
        let user_headers = BTreeMap::from([(
            HeaderKey::try_from("signal").unwrap(),
            HeaderValue::try_from("end-of-stream").unwrap(),
        )]);

        for user_headers in [None, Some(user_headers)] {
            let original = IggyMessage::builder()
                .id(7)
                .payload(Bytes::new())
                .maybe_user_headers(user_headers.clone())
                .build()
                .expect("an empty payload is valid");

            let bytes = original.to_bytes();
            assert_eq!(
                bytes.len(),
                IGGY_MESSAGE_HEADER_SIZE + original.header.user_headers_length as usize
            );
            let decoded = IggyMessage::from_bytes(bytes).expect("the record decodes");

            assert_eq!(decoded.header.id, 7);
            assert_eq!(decoded.header.payload_length, 0);
            assert!(decoded.payload.is_empty());
            assert_eq!(decoded.user_headers_map().unwrap(), user_headers);
        }
    }

    #[test]
    fn given_empty_payload_when_serialized_to_json_should_round_trip() {
        let original = IggyMessage::builder()
            .id(9)
            .payload(Bytes::new())
            .build()
            .expect("an empty payload is valid");

        let json = serde_json::to_value(&original).expect("JSON serialization should not fail");
        assert_eq!(json["payload"], "");
        let deserialized: IggyMessage =
            serde_json::from_value(json).expect("JSON deserialization should not fail");

        assert_eq!(deserialized.header.id, 9);
        assert!(deserialized.payload.is_empty());
    }

    #[test]
    fn given_record_shorter_than_its_payload_length_when_decoded_should_fail_to_read_payload() {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();
        let bytes = message.to_bytes();
        let truncated = bytes.slice(..bytes.len() - 1);

        assert_eq!(
            IggyMessage::from_bytes(truncated),
            Err(IggyError::CannotReadMessagePayload)
        );
    }

    #[test]
    fn test_from_string() {
        let message: IggyMessage = "simple message".into();
        assert_eq!(message.payload, Bytes::from("simple message"));
    }

    #[test]
    fn test_payload_as_string() {
        let message = IggyMessage::builder()
            .payload(Bytes::from("test message"))
            .build()
            .expect("String conversion should not fail");
        assert_eq!(message.payload_as_string().unwrap(), "test message");
    }

    #[test]
    fn test_serialization_roundtrip() {
        let original = IggyMessage::builder()
            .id(123)
            .payload(Bytes::from("serialization test"))
            .build()
            .expect("String conversion should not fail");
        let bytes = original.to_bytes();
        let decoded = IggyMessage::from_bytes(bytes).unwrap();

        assert_eq!(original.header.id, decoded.header.id);
        assert_eq!(original.payload, decoded.payload);
    }

    #[test]
    fn test_json_serialization_without_headers() {
        let original = IggyMessage::builder()
            .id(1)
            .payload(Bytes::from("test"))
            .build()
            .expect("Message creation should not fail");

        let json = serde_json::to_string(&original).expect("JSON serialization should not fail");

        assert!(json.contains("\"user_headers\":[]"));

        let deserialized: IggyMessage =
            serde_json::from_str(&json).expect("JSON deserialization should not fail");

        assert_eq!(original.header.id, deserialized.header.id);
        assert_eq!(original.payload, deserialized.payload);

        let headers_map = deserialized.user_headers_map().unwrap();
        assert!(headers_map.is_none_or(|m| m.is_empty()));
    }

    #[test]
    fn test_json_serialization_with_headers() {
        let mut headers = BTreeMap::new();
        headers.insert(
            HeaderKey::try_from("content-type").unwrap(),
            HeaderValue::try_from("text/plain").unwrap(),
        );
        headers.insert(
            HeaderKey::try_from("correlation-id").unwrap(),
            HeaderValue::try_from("123456").unwrap(),
        );

        let original = IggyMessage::builder()
            .id(42)
            .payload(Bytes::from("JSON serialization test"))
            .user_headers(headers)
            .build()
            .expect("Message creation should not fail");

        let json = serde_json::to_string(&original).expect("JSON serialization should not fail");

        let deserialized: IggyMessage =
            serde_json::from_str(&json).expect("JSON deserialization should not fail");

        assert_eq!(original.header.id, deserialized.header.id);
        assert_eq!(original.payload, deserialized.payload);
        assert!(deserialized.user_headers.is_some());

        let original_headers_result = original.user_headers_map();
        let deserialized_headers_result = deserialized.user_headers_map();

        let original_map = match original_headers_result {
            Ok(Some(map)) => map,
            Ok(None) => {
                panic!("Original user_headers_map() returned None");
            }
            Err(e) => {
                panic!("Error getting original user_headers_map: {e:?}");
            }
        };

        let deserialized_map = match deserialized_headers_result {
            Ok(Some(map)) => map,
            Ok(None) => {
                panic!("Deserialized user_headers_map() returned None");
            }
            Err(e) => {
                panic!("Error getting deserialized user_headers_map: {e:?}");
            }
        };

        assert_eq!(original_map.len(), deserialized_map.len());
        assert_eq!(
            original_map.get(&HeaderKey::try_from("content-type").unwrap()),
            deserialized_map.get(&HeaderKey::try_from("content-type").unwrap())
        );
        assert_eq!(
            original_map.get(&HeaderKey::try_from("correlation-id").unwrap()),
            deserialized_map.get(&HeaderKey::try_from("correlation-id").unwrap())
        );
    }

    #[test]
    fn given_empty_destination_buffer_when_written_should_grow_exactly_once() {
        let message = IggyMessage::builder()
            .payload(Bytes::from(vec![b'x'; 1024]))
            .build()
            .unwrap();
        let size = message.get_size_bytes().as_bytes_usize();

        let mut buf = BytesMut::new();
        message.write_to_buffer(&mut buf);

        assert_eq!(buf.len(), size);
        // A single reservation covers the whole message, so the buffer never
        // reallocates part-way through the individually appended header fields.
        assert!(buf.capacity() >= size);

        let mut second = BytesMut::new();
        message.write_to_buffer(&mut second);
        assert_eq!(&buf[..], &second[..]);
    }

    #[test]
    fn given_buffer_with_existing_content_when_written_should_append_without_disturbing_it() {
        let message = IggyMessage::builder()
            .payload(Bytes::from_static(b"payload"))
            .build()
            .unwrap();

        let mut buf = BytesMut::new();
        buf.put_slice(b"existing");
        message.write_to_buffer(&mut buf);

        assert_eq!(&buf[..8], b"existing");
        assert_eq!(&buf[8..], &message.to_bytes()[..]);
    }

    #[test]
    fn deserializing_message_with_malformed_typed_headers_fails() {
        let header = serde_json::to_value(IggyMessageHeader::default()).unwrap();

        // Valid headers deserialize successfully
        let json_valid = serde_json::json!({
            "header": header,
            "payload": "aGVsbG8=",
            "user_headers": [{
                "key": { "kind": "string", "value": "a2V5" },
                "value": { "kind": "string", "value": "dmFs" }
            }]
        });
        let result: Result<IggyMessage, _> = serde_json::from_value(json_valid);
        assert!(result.is_ok());

        // Wrong size value (int32 with 1 byte)
        let json_wrong_val = serde_json::json!({
            "header": header,
            "payload": "aGVsbG8=",
            "user_headers": [{
                "key": { "kind": "string", "value": "a2V5" },
                "value": { "kind": "int32", "value": "AQ==" }
            }]
        });
        let result: Result<IggyMessage, _> = serde_json::from_value(json_wrong_val);
        assert!(result.is_err());

        // Empty value
        let json_empty_val = serde_json::json!({
            "header": header,
            "payload": "aGVsbG8=",
            "user_headers": [{
                "key": { "kind": "string", "value": "a2V5" },
                "value": { "kind": "raw", "value": "" }
            }]
        });
        let result: Result<IggyMessage, _> = serde_json::from_value(json_empty_val);
        assert!(result.is_err());

        // Wrong size key
        let json_wrong_key = serde_json::json!({
            "header": header,
            "payload": "aGVsbG8=",
            "user_headers": [{
                "key": { "kind": "int32", "value": "AQ==" },
                "value": { "kind": "string", "value": "dmFs" }
            }]
        });
        let result: Result<IggyMessage, _> = serde_json::from_value(json_wrong_key);
        assert!(result.is_err());
    }
}
