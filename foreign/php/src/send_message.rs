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

use bytes::Bytes;
use ext_php_rs::{
    binary_slice::BinarySlice, exception::PhpResult, php_class, php_impl, types::Zval,
};
use iggy::prelude::{
    IggyError, IggyMessage as RustIggyMessage, IggyMessageHeader, IggyTimestamp, MAX_PAYLOAD_SIZE,
    SendMessagesConfirmationResponse as RustSendMessagesConfirmationResponse,
    SendMessagesResponse as RustSendMessagesResponse,
};

use crate::client::unsigned_argument;
use crate::error::to_php_exception;
use crate::receive_message::{PhpBytes, PhpDecimal, copy_message};
use crate::user_header::{UserHeader, header_map, user_headers};

/// A PHP class representing a message to be sent.
#[php_class]
#[php(name = "Iggy\\SendMessage")]
pub struct SendMessage {
    pub(crate) inner: RustIggyMessage,
}

impl Clone for SendMessage {
    fn clone(&self) -> Self {
        Self {
            inner: copy_message(&self.inner),
        }
    }
}

#[php_impl]
impl SendMessage {
    /// Constructs a new `SendMessage` instance from a PHP string.
    ///
    /// PHP strings are byte strings, so this accepts both text and binary payloads.
    /// `user_headers` is a list of `Iggy\UserHeader`, and a key that comes twice is refused.
    /// `id` is an unsigned 128-bit number, as an int or a decimal string. Null and 0 give the
    /// message a random id when it is sent.
    #[php(constructor)]
    #[expect(
        clippy::needless_pass_by_value,
        reason = "ext-php-rs extracts BinarySlice by value"
    )]
    pub fn __construct(
        data: BinarySlice<'_, u8>,
        user_headers: Option<Vec<&UserHeader>>,
        id: Option<&Zval>,
    ) -> PhpResult<Self> {
        let id: Option<u128> = id
            .filter(|id| !id.is_null())
            .map(|id| unsigned_argument(id, "id"))
            .transpose()?;
        let user_headers = user_headers.filter(|headers| !headers.is_empty());
        let bytes: &[u8] = &data;
        let inner = if let Some(headers) = user_headers {
            let parsed_headers = header_map(&headers)?;
            RustIggyMessage::builder()
                .maybe_id(id)
                .payload(Bytes::copy_from_slice(bytes))
                .user_headers(parsed_headers)
                .build()
                .map_err(to_php_exception)?
        } else {
            let payload_length = u32::try_from(bytes.len())
                .ok()
                .filter(|length| *length <= MAX_PAYLOAD_SIZE)
                .ok_or_else(|| to_php_exception(IggyError::TooBigMessagePayload))?;
            RustIggyMessage {
                header: IggyMessageHeader {
                    checksum: 0,
                    id: id.unwrap_or(0),
                    offset: 0,
                    timestamp: 0,
                    origin_timestamp: IggyTimestamp::now().as_micros(),
                    user_headers_length: 0,
                    payload_length,
                    reserved: 0,
                },
                payload: Bytes::copy_from_slice(bytes),
                user_headers: None,
            }
        };

        Ok(Self { inner })
    }

    #[php(getter)]
    pub const fn id(&self) -> PhpDecimal {
        PhpDecimal(self.inner.header.id)
    }

    #[php(getter)]
    /// The bytes are copied into a PHP string on each getter call; cache the result in PHP if
    /// the payload will be read repeatedly.
    pub fn payload(&self) -> PhpBytes {
        PhpBytes(self.inner.payload.clone())
    }

    /// The user headers in the order of their keys, rebuilt on each getter call.
    #[php(getter, change_case = "snake_case")]
    pub fn user_headers(&self) -> PhpResult<Vec<UserHeader>> {
        user_headers(&self.inner)
    }
}

/// A PHP class representing the commit confirmations of a send.
#[php_class]
#[php(name = "Iggy\\SendMessagesResponse")]
pub struct SendMessagesResponse {
    pub(crate) inner: RustSendMessagesResponse,
}

impl From<RustSendMessagesResponse> for SendMessagesResponse {
    fn from(inner: RustSendMessagesResponse) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl SendMessagesResponse {
    /// One confirmation per partition the batch landed in.
    ///
    /// The list is empty when the server reports no offsets. A server can commit a
    /// batch it has no offsets to describe, so check for an empty array instead of
    /// indexing.
    ///
    /// The confirmations are rebuilt on each getter call; cache the result in PHP if
    /// they will be read repeatedly.
    #[php(getter)]
    pub fn confirmations(&self) -> Vec<SendMessagesConfirmation> {
        self.inner
            .confirmations
            .iter()
            .cloned()
            .map(SendMessagesConfirmation::from)
            .collect()
    }
}

/// A PHP class representing where one partition's batch was committed.
#[php_class]
#[php(name = "Iggy\\SendMessagesConfirmation")]
pub struct SendMessagesConfirmation {
    pub(crate) inner: RustSendMessagesConfirmationResponse,
}

impl From<RustSendMessagesConfirmationResponse> for SendMessagesConfirmation {
    fn from(inner: RustSendMessagesConfirmationResponse) -> Self {
        Self { inner }
    }
}

#[php_impl]
impl SendMessagesConfirmation {
    #[php(getter, change_case = "snake_case")]
    pub const fn stream_id(&self) -> u32 {
        self.inner.stream_id
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn topic_id(&self) -> u32 {
        self.inner.topic_id
    }

    #[php(getter, change_case = "snake_case")]
    pub const fn partition_id(&self) -> u32 {
        self.inner.partition_id
    }

    /// The offset assigned to the first message of the batch in this partition.
    ///
    /// Delivery is at-least-once, so an earlier retry may already have committed the
    /// same batch at a lower offset. The value never implies uniqueness.
    ///
    /// Confirmation follows VSR quorum commit. Persisted message durability also
    /// requires recoverable stable-storage copies on the quorum.
    #[php(getter, change_case = "snake_case")]
    pub const fn base_offset(&self) -> u64 {
        self.inner.base_offset
    }
}
