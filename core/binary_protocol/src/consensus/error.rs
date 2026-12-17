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

use super::command::Command;
use thiserror::Error;

/// Why a consensus header or frame was refused.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ConsensusError {
    /// The `command` byte is not one that the typed header accepts.
    #[error("invalid command: expected {expected:?}, found {found:?}")]
    InvalidCommand {
        /// The command that the typed header accepts.
        expected: Command,
        /// The command that the frame carries.
        found: Command,
    },

    /// The `size` field is not the frame length that the header requires.
    #[error("invalid size: expected {expected:?}, found {found:?}")]
    InvalidSize {
        /// The frame length in bytes that the header requires.
        expected: u32,
        /// The frame length in bytes that the frame carries.
        found: u32,
    },

    /// A checksum does not match. No decoder in this crate returns it.
    #[error("invalid checksum")]
    InvalidChecksum,

    /// The frame seal does not match the header bytes, see
    /// [`ConsensusHeader::verify_frame`](super::ConsensusHeader::verify_frame).
    #[error(
        "{command:?}: header checksum {found:#034x} does not cover the frame (expected \
         {expected:#034x}){}",
        if *found == 0 {
            ". A zeroed checksum is the signature of a peer predating the frame seal, \
             which is a hard version break: replicas must be upgraded together, with the \
             cluster down"
        } else {
            ""
        }
    )]
    FrameChecksumMismatch {
        /// The command of the refused frame.
        command: Command,
        /// The seal computed over the received header bytes.
        expected: u128,
        /// The seal that the frame carries. Zero from a peer that predates the frame seal.
        found: u128,
    },

    /// The frame belongs to another cluster. No decoder in this crate returns it.
    #[error("invalid cluster ID")]
    InvalidCluster,

    /// A header field breaks a rule of its command. The text names the field and the rule.
    #[error("invalid field: {0}")]
    InvalidField(String),

    // -- Reserved for future consensus validation --
    // These variants exist in the original iggy_common implementation
    // and will be used when the consensus crate migrates to this crate.
    /// A prepare with a nonzero `parent_padding`. Not returned yet.
    #[error("parent_padding must be 0")]
    PrepareParentPaddingNonZero,

    /// A prepare with a nonzero `request_checksum_padding`. Not returned yet.
    #[error("request_checksum_padding must be 0")]
    PrepareRequestChecksumPaddingNonZero,

    /// A [`CommitHeader`](super::CommitHeader) whose command is not `Commit`.
    #[error("command must be Commit")]
    CommitInvalidCommand,

    /// A [`ReplyHeader`](super::ReplyHeader) whose command is not `Reply`.
    #[error("command must be Reply")]
    ReplyInvalidCommand,

    /// A reply with a nonzero `request_checksum_padding`. Not returned yet.
    #[error("request_checksum_padding must be 0")]
    ReplyRequestChecksumPaddingNonZero,

    /// A reply with a nonzero `context_padding`. Not returned yet.
    #[error("context_padding must be 0")]
    ReplyContextPaddingNonZero,

    /// The header bytes hold a value that a field type does not accept, such as an unknown
    /// `command` byte.
    #[error("invalid bit pattern in header (enum discriminant out of range)")]
    InvalidBitPattern,

    // Consequence deliberately left out: `RequestHeader` reaches here too, and a
    // client frame is denied with `InvalidCommand` rather than stalling a
    // consensus group. The plane-specific outcome belongs to the call site that
    // handles it.
    // "Likely", not asserted: replica frames authenticate the byte (frame seal
    // or prepare identity) before this is raised, but a client `Request` has
    // neither checksum, so its byte stays unverifiable.
    /// The `operation` byte names an operation that this build does not define.
    #[error(
        "operation {operation:#04x} is not known to this build; the sender likely runs \
         another release"
    )]
    UnsupportedOperation {
        /// The raw `operation` byte.
        operation: u8,
    },

    /// A client-bound command (`Reply` or `Eviction`) arrived on the inbound path.
    #[error("client-bound command {0:?} cannot be dispatched on inbound path")]
    ClientBoundCommand(Command),
}
