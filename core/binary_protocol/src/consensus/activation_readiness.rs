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

use super::{Command, ConsensusError, ConsensusHeader, GenericHeader, HEADER_SIZE, Operation};
use crate::requests::cluster::WireActivationReadiness;
use bytemuck::{CheckedBitPattern, NoUninit};

/// Sealed metadata-link frame carrying one release activation readiness challenge or reply.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct ActivationReadinessHeader(pub GenericHeader);

impl ActivationReadinessHeader {
    /// Size of the sealed header and its fixed-length readiness body.
    pub const FRAME_SIZE: u32 = 348;
}

const _: () = assert!(
    ActivationReadinessHeader::FRAME_SIZE as usize == HEADER_SIZE + WireActivationReadiness::SIZE
);

impl ConsensusHeader for ActivationReadinessHeader {
    const COMMAND: Command = Command::ActivationReadiness;
    const FRAME_SEALED: bool = true;

    fn checksum(&self) -> u128 {
        self.0.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.0.checksum = checksum;
    }

    fn operation(&self) -> Operation {
        Operation::Reserved
    }

    fn command(&self) -> Command {
        self.0.command
    }

    fn size(&self) -> u32 {
        self.0.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        let header = &self.0;
        if header.command != Self::COMMAND {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: header.command,
            });
        }
        if header.size != Self::FRAME_SIZE {
            return Err(ConsensusError::InvalidSize {
                expected: Self::FRAME_SIZE,
                found: header.size,
            });
        }
        if header.release != 0
            || header.configuration_epoch != 0
            || header
                .reserved_frame
                .iter()
                .chain(&header.reserved_command)
                .any(|&byte| byte != 0)
        {
            return Err(ConsensusError::InvalidField(
                "activation readiness reserved fields must be zero".to_owned(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_readiness_frame_when_validating_should_require_its_command_size_and_reserved_bytes()
    {
        let mut bytes = [0; HEADER_SIZE];
        bytes[60] = Command::ActivationReadiness as u8;
        let mut header = ActivationReadinessHeader(bytemuck::checked::pod_read_unaligned(&bytes));
        header.0.size = ActivationReadinessHeader::FRAME_SIZE;
        assert!(header.validate().is_ok());
        header.0.command = Command::ForwardCompletion;
        assert!(matches!(
            header.validate(),
            Err(ConsensusError::InvalidCommand { .. })
        ));
        header.0.command = Command::ActivationReadiness;
        header.0.size -= 1;
        assert!(matches!(
            header.validate(),
            Err(ConsensusError::InvalidSize { .. })
        ));
        header.0.size += 1;
        header.0.reserved_command[0] = 1;
        assert!(matches!(
            header.validate(),
            Err(ConsensusError::InvalidField(_))
        ));
    }
}
