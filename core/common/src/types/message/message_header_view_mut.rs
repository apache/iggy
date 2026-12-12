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

use crate::{
    IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE, IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE,
    IGGY_MESSAGE_ID_OFFSET_RANGE, IGGY_MESSAGE_OFFSET_OFFSET_RANGE,
    IGGY_MESSAGE_ORIGIN_TIMESTAMP_OFFSET_RANGE, IGGY_MESSAGE_PAYLOAD_LENGTH_OFFSET_RANGE,
    IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE,
};

use super::message_header::header_field_bytes;

/// A typed, in-place view of a raw header in a buffer
#[derive(Debug)]
pub struct IggyMessageHeaderViewMut<'a> {
    /// The header data. Must be at least `IGGY_MESSAGE_HEADER_SIZE` bytes.
    data: &'a mut [u8],
}

impl<'a> IggyMessageHeaderViewMut<'a> {
    /// Construct a mutable view over the header slice.
    pub const fn new(data: &'a mut [u8]) -> Self {
        Self { data }
    }

    /// The stored checksum, which covers the message bytes after it.
    #[must_use]
    pub fn checksum(&self) -> u64 {
        u64::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE,
        ))
    }

    /// The message id.
    #[must_use]
    pub fn id(&self) -> u128 {
        u128::from_le_bytes(header_field_bytes(self.data, IGGY_MESSAGE_ID_OFFSET_RANGE))
    }

    /// Offset of the message in its partition.
    #[must_use]
    pub fn offset(&self) -> u64 {
        u64::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_OFFSET_OFFSET_RANGE,
        ))
    }

    /// Append time in microseconds.
    #[must_use]
    pub fn timestamp(&self) -> u64 {
        u64::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE,
        ))
    }

    /// Creation time in microseconds.
    #[must_use]
    pub fn origin_timestamp(&self) -> u64 {
        u64::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_ORIGIN_TIMESTAMP_OFFSET_RANGE,
        ))
    }

    /// Size in bytes of the user headers.
    #[must_use]
    pub fn headers_length(&self) -> u32 {
        u32::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_HEADERS_LENGTH_OFFSET_RANGE,
        ))
    }

    /// Size in bytes of the payload.
    #[must_use]
    pub fn payload_length(&self) -> u32 {
        u32::from_le_bytes(header_field_bytes(
            self.data,
            IGGY_MESSAGE_PAYLOAD_LENGTH_OFFSET_RANGE,
        ))
    }

    /// Writes the checksum, which covers the message bytes after it.
    pub fn set_checksum(&mut self, value: u64) {
        let bytes = value.to_le_bytes();
        self.data[IGGY_MESSAGE_CHECKSUM_OFFSET_RANGE].copy_from_slice(&bytes);
    }

    /// Writes the message id.
    pub fn set_id(&mut self, value: u128) {
        let bytes = value.to_le_bytes();
        self.data[IGGY_MESSAGE_ID_OFFSET_RANGE].copy_from_slice(&bytes);
    }

    /// Writes the offset of the message in its partition.
    pub fn set_offset(&mut self, value: u64) {
        let bytes = value.to_le_bytes();
        self.data[IGGY_MESSAGE_OFFSET_OFFSET_RANGE].copy_from_slice(&bytes);
    }

    /// Writes the append time in microseconds.
    pub fn set_timestamp(&mut self, value: u64) {
        let bytes = value.to_le_bytes();
        self.data[IGGY_MESSAGE_TIMESTAMP_OFFSET_RANGE].copy_from_slice(&bytes);
    }
}
