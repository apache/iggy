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

use std::fmt;

use super::COMMAND_BYTES_MAX;
use super::registry::CommandKind;

/// Bytes ahead of a command's payload: the kind and reserved padding that
/// keeps the payload 8-byte aligned inside the prepare body.
pub const MACHINE_COMMAND_HEADER_SIZE: usize = 8;

/// A state-machine command: the body of a prepare with
/// [`Operation::StateMachineCommand`], borrowing its payload.
///
/// [`Operation::StateMachineCommand`]: iggy_binary_protocol::Operation::StateMachineCommand
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineCommand<'a> {
    /// The kind, which names the state machine that applies the command.
    pub kind: CommandKind,
    /// The bytes past the header, which only that machine reads.
    pub payload: &'a [u8],
}

impl<'a> MachineCommand<'a> {
    /// # Errors
    /// Returns an error for a body shorter than its header, padding that is not
    /// zero, or a body above [`COMMAND_BYTES_MAX`].
    pub fn decode(body: &'a [u8]) -> Result<Self, CommandDecodeError> {
        if body.len() > COMMAND_BYTES_MAX {
            return Err(CommandDecodeError::TooLarge { length: body.len() });
        }
        let Some(([low, high, reserved @ ..], payload)) =
            body.split_first_chunk::<MACHINE_COMMAND_HEADER_SIZE>()
        else {
            return Err(CommandDecodeError::Short { length: body.len() });
        };
        if reserved.iter().any(|byte| *byte != 0) {
            return Err(CommandDecodeError::ReservedBytes);
        }
        Ok(Self {
            kind: CommandKind(u16::from_le_bytes([*low, *high])),
            payload,
        })
    }

    /// The prepare body of this command.
    ///
    /// # Errors
    /// Returns an error when the body would exceed [`COMMAND_BYTES_MAX`].
    #[cfg(any(test, feature = "simulator"))]
    pub fn encode(&self) -> Result<Vec<u8>, CommandEncodeError> {
        let mut body = vec![0; self.encoded_len()?];
        self.encode_into(&mut body);
        Ok(body)
    }

    /// The length of the command's prepare body.
    ///
    /// # Errors
    /// Returns an error when the body would exceed [`COMMAND_BYTES_MAX`].
    pub const fn encoded_len(&self) -> Result<usize, CommandEncodeError> {
        let length = MACHINE_COMMAND_HEADER_SIZE + self.payload.len();
        if length > COMMAND_BYTES_MAX {
            return Err(CommandEncodeError::TooLarge { length });
        }
        Ok(length)
    }

    /// Write the body into `out`, which holds exactly
    /// [`Self::encoded_len`] zeroed bytes.
    pub(crate) fn encode_into(&self, out: &mut [u8]) {
        let (header, payload) = out.split_at_mut(MACHINE_COMMAND_HEADER_SIZE);
        header[..size_of::<u16>()].copy_from_slice(&self.kind.0.to_le_bytes());
        payload.copy_from_slice(self.payload);
    }
}

/// Why a prepare body is not a [`MachineCommand`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandDecodeError {
    /// The body ends inside the header.
    Short {
        /// Length of the body in bytes.
        length: usize,
    },
    /// The body is above [`COMMAND_BYTES_MAX`].
    TooLarge {
        /// Length of the body in bytes.
        length: usize,
    },
    /// The padding after the kind is not zero.
    ReservedBytes,
}

impl fmt::Display for CommandDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Short { length } => {
                write!(
                    f,
                    "command body of {length} bytes is shorter than its header"
                )
            }
            Self::TooLarge { length } => write!(
                f,
                "command body of {length} bytes exceeds the {COMMAND_BYTES_MAX} byte limit"
            ),
            Self::ReservedBytes => f.write_str("command header padding is not zero"),
        }
    }
}

impl std::error::Error for CommandDecodeError {}

/// Why a [`MachineCommand`] has no prepare body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandEncodeError {
    /// The body would be above [`COMMAND_BYTES_MAX`].
    TooLarge {
        /// Length the body would have in bytes.
        length: usize,
    },
}

impl fmt::Display for CommandEncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge { length } => write!(
                f,
                "command of {length} bytes exceeds the {COMMAND_BYTES_MAX} byte limit"
            ),
        }
    }
}

impl std::error::Error for CommandEncodeError {}

#[cfg(test)]
mod tests {
    use super::*;

    const fn command(kind: u16, payload: &[u8]) -> MachineCommand<'_> {
        MachineCommand {
            kind: CommandKind(kind),
            payload,
        }
    }

    #[test]
    fn given_a_payload_when_round_tripping_should_keep_kind_and_bytes() {
        let body = command(7, b"floor").encode().unwrap();
        assert_eq!(body.len(), MACHINE_COMMAND_HEADER_SIZE + 5);
        let command = MachineCommand::decode(&body).unwrap();
        assert_eq!(command.kind, CommandKind(7));
        assert_eq!(command.payload, b"floor");
    }

    #[test]
    fn given_an_empty_payload_when_decoding_should_accept_the_bare_header() {
        let body = command(u16::MAX, &[]).encode().unwrap();
        let command = MachineCommand::decode(&body).unwrap();
        assert_eq!(command.kind, CommandKind(u16::MAX));
        assert_eq!(command.payload, b"");
    }

    #[test]
    fn given_malformed_bodies_when_decoding_should_refuse_them() {
        assert_eq!(
            MachineCommand::decode(&[1, 0, 0]),
            Err(CommandDecodeError::Short { length: 3 })
        );
        let mut body = command(1, b"x").encode().unwrap();
        body[size_of::<u16>()] = 1;
        assert_eq!(
            MachineCommand::decode(&body),
            Err(CommandDecodeError::ReservedBytes)
        );
        let oversized = vec![0; COMMAND_BYTES_MAX + 1];
        assert_eq!(
            MachineCommand::decode(&oversized),
            Err(CommandDecodeError::TooLarge {
                length: COMMAND_BYTES_MAX + 1
            })
        );
        assert_eq!(
            command(1, &oversized[MACHINE_COMMAND_HEADER_SIZE..]).encode(),
            Err(CommandEncodeError::TooLarge {
                length: COMMAND_BYTES_MAX + 1
            })
        );
    }
}
