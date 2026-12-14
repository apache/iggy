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

//! [`WireError`], the error of every encoder and decoder of this crate.

use std::borrow::Cow;

/// Protocol-local error type for wire format encode/decode failures.
///
/// Intentionally decoupled from `IggyError` to keep the protocol crate
/// free of domain dependencies. Conversion to `IggyError` happens at
/// the boundary (SDK / server).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    /// A read went past the end of the buffer.
    #[error("unexpected end of buffer at offset {offset}: need {need} bytes, have {have}")]
    UnexpectedEof {
        /// Byte offset in the buffer where the read starts.
        offset: usize,
        /// Bytes the read needs.
        need: usize,
        /// Bytes left in the buffer from `offset`, zero when `offset` is past the end.
        have: usize,
    },

    /// A string field does not hold valid UTF-8.
    #[error("invalid utf-8 at offset {offset}")]
    InvalidUtf8 {
        /// Byte offset of the first byte of the string.
        offset: usize,
    },

    /// A command code that the dispatch registry does not know.
    #[error("unknown command code: {0}")]
    UnknownCommand(u32),

    /// A tag byte with no meaning for the type that the decoder reads.
    #[error("unknown discriminant {value} for {type_name} at offset {offset}")]
    UnknownDiscriminant {
        /// Name of the wire type, for the message.
        type_name: &'static str,
        /// The tag byte read.
        value: u8,
        /// Byte offset of the tag byte.
        offset: usize,
    },

    /// An encoder got a value that its length or count field cannot hold.
    #[error("payload too large: {size} bytes, max {max}")]
    PayloadTooLarge {
        /// Byte length, or element count, of the value.
        size: usize,
        /// Largest value that the field holds.
        max: usize,
    },

    /// The system random source failed while it made the random request id of a metadata or
    /// session request.
    #[error("secure random source unavailable")]
    RandomSourceUnavailable,

    /// A field breaks a rule of the protocol. The text names the rule.
    #[error("validation failed: {0}")]
    Validation(Cow<'static, str>),

    /// A batch whose `batch_checksum` does not match the one computed from its bytes.
    #[error(
        "invalid batch checksum: stored {stored}, computed {computed}, base offset {base_offset}"
    )]
    InvalidBatchChecksum {
        /// Checksum in the batch header.
        stored: u64,
        /// Checksum computed from the batch.
        computed: u64,
        /// `base_offset` of the batch.
        base_offset: u64,
    },

    /// A message whose frame checksum does not match the one computed from its bytes.
    #[error("invalid message checksum: stored {stored}, computed {computed}, offset {offset}")]
    InvalidMessageChecksum {
        /// Checksum in the frame header.
        stored: u64,
        /// Checksum computed from the frame.
        computed: u64,
        /// Offset of the message: `base_offset` of the batch plus its `offset_delta`.
        offset: u64,
    },

    /// A message whose origin timestamp is more than
    /// [`MAX_TIMESTAMP_DELTA_MICROS`](crate::batch::MAX_TIMESTAMP_DELTA_MICROS) after the
    /// earliest one of its batch. The value is the delta in microseconds.
    #[error("message timestamp delta {0} exceeds the batch maximum")]
    InvalidMessageTimestampDelta(u64),
}
