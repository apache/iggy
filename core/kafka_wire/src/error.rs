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

use thiserror::Error;

/// What the wire layer rejects: a frame its length prefix does not cover, a frame above the
/// host's size cap, or a body that `kafka_protocol` or the bounds guard refuses.
#[derive(Debug, Error)]
pub enum KafkaWireError {
    /// A field declares more bytes than the frame has left. The bounds guard returns it, and a
    /// host does for a frame shorter than a request header.
    #[error("buffer underflow: needed {needed} bytes, remaining {remaining}")]
    BufferUnderflow {
        /// Bytes the field needs.
        needed: usize,
        /// Bytes left in the frame.
        remaining: usize,
    },
    /// A frame length prefix of zero or below, which no Kafka request has.
    #[error("invalid frame length: {0}")]
    InvalidFrameLength(i32),
    /// A frame or a field above a size cap: the host's frame cap, or the bounds guard's cap on a
    /// SASL token.
    #[error("request exceeds max frame size ({max_bytes} bytes): {actual_bytes} bytes")]
    FrameTooLarge {
        /// The cap, in bytes.
        max_bytes: usize,
        /// The size that passed it, in bytes.
        actual_bytes: usize,
    },
    /// Metadata's per-topic `name` is nullable on the wire (v10+ allows topic-id-only lookups),
    /// but a host that only echoes names back has no response to build for a null one.
    #[error("null topic name in request")]
    NullTopicName,
    /// Wraps a `kafka_protocol` decode/encode failure (`anyhow::Error`, no stable variant
    /// taxonomy on the wire-format crate's side).
    #[error("malformed request: {0}")]
    Malformed(String),
    /// The bounds guard walked more array elements in one request than
    /// `bounds_guard::MAX_REQUEST_ELEMENTS`. Its own variant, because a well-formed request of a
    /// real client can reach it, where `Malformed` is a broken one.
    #[error(
        "malformed request: request element budget exceeded: {requested} more requested, \
         {remaining} remaining"
    )]
    TooManyElements {
        /// Elements of the array that passed the budget.
        requested: usize,
        /// Elements the budget had left before that array.
        remaining: usize,
    },
}

/// A result that fails with [`KafkaWireError`]. The record conversion of [`crate::records`] and
/// the SASL parser of [`crate::sasl`] have their own errors.
pub type Result<T> = std::result::Result<T, KafkaWireError>;
