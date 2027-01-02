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

use iggy::prelude::{
    Checkpoint as RustCheckpoint, GeoReceivedMessage as RustGeoReceivedMessage, IggyMessage,
    PollOptions, PolledMessages as RustPolledMessages, PollingStrategy,
    ReceivedMessage as RustReceivedMessage,
};
use iggy_binary_protocol::primitives::user_headers::WireUserHeaders;
use iggy_common::{IggyError, MAX_PAYLOAD_SIZE};

use crate::ffi;
use crate::geo_consumer::GeoOrigin;

/// The bridge has no constructor for it, so C++ gets one only from a batch or message.
pub struct Checkpoint(pub(crate) RustCheckpoint);

/// The bridge has no constructor for it, so C++ gets one only from a batch or a read error.
pub struct Continuation(pub(crate) PollingStrategy);

/// Zero-copy Rust owner of a polled batch exposed to C++ behind a shared handle.
///
/// Payloads stay in their wire `Bytes` slices without copying across FFI; checkpoints and
/// continuations read the private partition context and stamp directly from the inner batch.
pub struct PolledBatch {
    inner: Option<RustPolledMessages>,
}

/// Zero-copy Rust owner of a single [`RustReceivedMessage`] returned by `IggyConsumer::next`.
pub struct ReceivedMessageHandle {
    inner: Option<RustReceivedMessage>,
}

/// Zero-copy Rust owner of a single [`RustGeoReceivedMessage`] returned by `GeoConsumer::next`.
pub struct GeoReceivedMessageHandle {
    inner: Option<RustGeoReceivedMessage>,
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the C++ bridge carries the high 64 bits in a separate field"
)]
pub const fn low_u64(value: u128) -> u64 {
    value as u64
}

const fn header_to_ffi(message: &IggyMessage) -> ffi::PolledMessageHeader {
    ffi::PolledMessageHeader {
        checksum: message.header.checksum,
        id_lo: low_u64(message.header.id),
        id_hi: (message.header.id >> 64) as u64,
        offset: message.header.offset,
        timestamp: message.header.timestamp,
        origin_timestamp: message.header.origin_timestamp,
        user_headers_length: message.header.user_headers_length,
        payload_length: message.header.payload_length,
        reserved: message.header.reserved,
    }
}

fn decode_user_headers(message: &IggyMessage) -> Vec<ffi::HeaderEntry> {
    // Preserve unknown header kinds. A malformed header must not hide the rest of the batch.
    message
        .user_headers
        .as_ref()
        .and_then(|bytes| WireUserHeaders::from_bytes(bytes.clone()).ok())
        .map_or_else(Vec::new, |wire_headers| {
            wire_headers
                .iter()
                .map(|entry| ffi::HeaderEntry {
                    key: ffi::HeaderField {
                        kind: entry.key_kind.0,
                        value: entry.key.to_vec(),
                    },
                    value: ffi::HeaderField {
                        kind: entry.value_kind.0,
                        value: entry.value.to_vec(),
                    },
                })
                .collect()
        })
}

impl PolledBatch {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }

    pub(crate) const fn new(batch: RustPolledMessages) -> Self {
        Self { inner: Some(batch) }
    }

    pub const fn is_present(&self) -> bool {
        self.inner.is_some()
    }

    pub fn partition_id(&self) -> u32 {
        self.inner.as_ref().map_or(0, |batch| batch.partition_id)
    }

    pub fn current_offset(&self) -> u64 {
        self.inner.as_ref().map_or(0, |batch| batch.current_offset)
    }

    pub fn count(&self) -> u32 {
        self.inner.as_ref().map_or(0, |batch| batch.count)
    }

    pub fn len(&self) -> usize {
        self.inner.as_ref().map_or(0, |batch| batch.messages.len())
    }

    pub fn message_header(&self, index: usize) -> ffi::PolledMessageHeader {
        self.inner
            .as_ref()
            .and_then(|batch| batch.messages.get(index))
            .map_or_else(ffi::PolledMessageHeader::default, header_to_ffi)
    }

    pub fn message_payload(&self, index: usize) -> &[u8] {
        self.inner
            .as_ref()
            .and_then(|batch| batch.messages.get(index))
            .map_or(&[], |message| message.payload.as_ref())
    }

    pub fn message_user_headers(&self, index: usize) -> Vec<ffi::HeaderEntry> {
        self.inner
            .as_ref()
            .and_then(|batch| batch.messages.get(index))
            .map_or_else(Vec::new, decode_user_headers)
    }

    pub fn checkpoint(&self) -> Result<Box<Checkpoint>, String> {
        let len = self.len();
        len.checked_sub(1).map_or_else(
            || Err("Could not take a checkpoint: the batch is empty".to_owned()),
            |last| self.checkpoint_at(last),
        )
    }

    pub fn checkpoint_at(&self, index: usize) -> Result<Box<Checkpoint>, String> {
        let Some(batch) = self.inner.as_ref() else {
            return Err("Could not take a checkpoint: the batch is empty".to_owned());
        };
        let message = batch.messages.get(index).ok_or_else(|| {
            format!(
                "Could not take a checkpoint: index {index} is out of range for {} messages",
                batch.messages.len()
            )
        })?;
        Ok(Box::new(Checkpoint(RustCheckpoint::stamped(
            batch.partition_id,
            message.header.offset,
            batch.context(),
            batch.stamp(),
        ))))
    }

    pub fn continuation(&self) -> Box<Continuation> {
        let strategy = self
            .inner
            .as_ref()
            .map_or_else(PollingStrategy::next, RustPolledMessages::continuation);
        Box::new(Continuation(strategy))
    }
}

impl ReceivedMessageHandle {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }

    pub(crate) const fn new(received: RustReceivedMessage) -> Self {
        Self {
            inner: Some(received),
        }
    }

    pub const fn is_present(&self) -> bool {
        self.inner.is_some()
    }

    pub fn partition_id(&self) -> u32 {
        self.inner
            .as_ref()
            .map_or(0, |received| received.partition_id)
    }

    pub fn current_offset(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |received| received.current_offset)
    }

    pub fn header(&self) -> ffi::PolledMessageHeader {
        self.inner
            .as_ref()
            .map_or_else(ffi::PolledMessageHeader::default, |received| {
                header_to_ffi(&received.message)
            })
    }

    pub fn payload(&self) -> &[u8] {
        self.inner
            .as_ref()
            .map_or(&[], |received| received.message.payload.as_ref())
    }

    pub fn user_headers(&self) -> Vec<ffi::HeaderEntry> {
        self.inner
            .as_ref()
            .map_or_else(Vec::new, |received| decode_user_headers(&received.message))
    }

    pub fn checkpoint(&self) -> Result<Box<Checkpoint>, String> {
        let received = self
            .inner
            .as_ref()
            .ok_or_else(|| "Could not take a checkpoint: no message present".to_owned())?;
        Ok(Box::new(Checkpoint(received.checkpoint())))
    }
}

impl GeoReceivedMessageHandle {
    pub(crate) const fn empty() -> Self {
        Self { inner: None }
    }

    pub(crate) const fn new(received: RustGeoReceivedMessage) -> Self {
        Self {
            inner: Some(received),
        }
    }

    pub const fn is_present(&self) -> bool {
        self.inner.is_some()
    }

    pub fn partition_id(&self) -> u32 {
        self.inner
            .as_ref()
            .map_or(0, |received| received.partition_id)
    }

    pub fn current_offset(&self) -> u64 {
        self.inner
            .as_ref()
            .map_or(0, |received| received.current_offset)
    }

    pub fn header(&self) -> ffi::PolledMessageHeader {
        self.inner
            .as_ref()
            .map_or_else(ffi::PolledMessageHeader::default, |received| {
                header_to_ffi(&received.message)
            })
    }

    pub fn payload(&self) -> &[u8] {
        self.inner
            .as_ref()
            .map_or(&[], |received| received.message.payload.as_ref())
    }

    pub fn user_headers(&self) -> Vec<ffi::HeaderEntry> {
        self.inner
            .as_ref()
            .map_or_else(Vec::new, |received| decode_user_headers(&received.message))
    }

    pub fn checkpoint(&self) -> Result<Box<Checkpoint>, String> {
        let received = self
            .inner
            .as_ref()
            .ok_or_else(|| "Could not take a checkpoint: no message present".to_owned())?;
        Ok(Box::new(Checkpoint(received.checkpoint())))
    }

    pub fn origin(&self) -> Result<Box<GeoOrigin>, String> {
        let received = self
            .inner
            .as_ref()
            .ok_or_else(|| "Could not take origin: no message present".to_owned())?;
        Ok(Box::new(GeoOrigin::new(received.origin.clone())))
    }
}

pub fn copy_bytes(bytes: &[u8], check_payload_size: bool) -> Result<Vec<u8>, String> {
    if check_payload_size && bytes.len() > MAX_PAYLOAD_SIZE as usize {
        return Err(format!(
            "Could not convert message: {}",
            IggyError::TooBigMessagePayload
        ));
    }
    Ok(bytes.to_vec())
}

pub const fn make_message(
    payload: Vec<u8>,
    user_headers: Vec<ffi::HeaderEntry>,
) -> ffi::IggyMessageToSend {
    ffi::IggyMessageToSend {
        id_lo: 0,
        id_hi: 0,
        payload,
        user_headers,
    }
}

pub fn default_poll_options() -> ffi::PollOptions {
    PollOptions::default().into()
}

impl Checkpoint {
    pub const fn partition_id(&self) -> u32 {
        self.0.partition_id()
    }

    pub const fn offset(&self) -> u64 {
        self.0.offset()
    }

    pub fn copy(&self) -> Box<Self> {
        Box::new(Self(self.0))
    }
}

impl Continuation {
    pub fn kind(&self) -> String {
        self.0.kind.to_string()
    }

    pub const fn value(&self) -> u64 {
        self.0.value
    }

    pub fn copy(&self) -> Box<Self> {
        Box::new(Self(self.0))
    }
}
