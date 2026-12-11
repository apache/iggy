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

use super::{Command, ConsensusError, ConsensusHeader, HEADER_SIZE, Operation};
use crate::codec::{read_u64_le, read_u128_le};
use crate::{WireDecode, WireEncode, WireError};
use bytemuck::{CheckedBitPattern, NoUninit};
use bytes::{BufMut, BytesMut};

/// Most [`ConsumerSession`] entries that one heartbeat body carries. `validate` refuses a longer
/// body.
pub const MAX_CONSUMER_SESSIONS_PER_HEARTBEAT: usize = 1024;

/// A transport-bound session observed by a replica, independent of client pings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumerSession {
    /// Consensus client id of the session, nonzero: decode refuses zero.
    pub client_id: u128,
    /// Session epoch, the commit op of the `Register` that created the session. Nonzero: decode
    /// refuses zero.
    pub session: u64,
}

impl ConsumerSession {
    /// Wire size of one entry in bytes: `client_id` as a little-endian u128, then `session` as a
    /// little-endian u64.
    pub const ENCODED_SIZE: usize = size_of::<u128>() + size_of::<u64>();
}

impl WireEncode for ConsumerSession {
    fn encoded_size(&self) -> usize {
        Self::ENCODED_SIZE
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u128_le(self.client_id);
        buf.put_u64_le(self.session);
    }
}

impl WireDecode for ConsumerSession {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let client_id = read_u128_le(buf, 0)?;
        let session = read_u64_le(buf, size_of::<u128>())?;
        if client_id == 0 || session == 0 {
            return Err(WireError::Validation(
                "consumer session identity must be nonzero".into(),
            ));
        }
        Ok((Self { client_id, session }, Self::ENCODED_SIZE))
    }
}

/// Same-release replica control frame with bounded, packed [`ConsumerSession`] entries.
///
/// A heartbeat renews only the named epochs;
/// absence from a batch does not authorize eviction. An incomplete gather
/// defers expiry, including when no sessions could be collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ConsumerSessionHeartbeatHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus whole [`ConsumerSession`] entries, at most
    /// [`MAX_CONSUMER_SESSIONS_PER_HEARTBEAT`].
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::ConsumerSessionHeartbeat`] or [`Command::SessionRetirementProgress`]: one layout
    /// serves both. `validate` refuses any other command.
    pub command: Command,
    /// Id of the sending node.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero: `validate` refuses a nonzero byte.
    pub reserved_frame: [u8; 66],
    /// 1 if any local shard failed to report its clients, otherwise 0.
    pub incomplete: u8,
    /// Bytes 129..248. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 119],
    /// Watermark of the retirement walk a report covers; zero for heartbeats.
    pub retired_through: u64,
}

const _: () = assert!(size_of::<ConsumerSessionHeartbeatHeader>() == HEADER_SIZE);

impl ConsensusHeader for ConsumerSessionHeartbeatHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::ConsumerSessionHeartbeat;

    fn accepts(command: Command) -> bool {
        matches!(
            command,
            Command::ConsumerSessionHeartbeat | Command::SessionRetirementProgress
        )
    }

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }

    fn operation(&self) -> Operation {
        Operation::Reserved
    }

    fn command(&self) -> Command {
        self.command
    }

    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if !Self::accepts(self.command) {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: self.command,
            });
        }
        let body_size = (self.size as usize).saturating_sub(HEADER_SIZE);
        if (self.size as usize) < HEADER_SIZE {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat size is smaller than its header".into(),
            ));
        }
        if body_size > MAX_CONSUMER_SESSIONS_PER_HEARTBEAT * ConsumerSession::ENCODED_SIZE {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat exceeds the batch limit".into(),
            ));
        }
        if !body_size.is_multiple_of(ConsumerSession::ENCODED_SIZE) {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat contains a truncated session".into(),
            ));
        }
        if self.incomplete > 1 {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat incomplete flag must be 0 or 1".into(),
            ));
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat release must be zero".into(),
            ));
        }
        if (self.command == Command::ConsumerSessionHeartbeat) != (self.retired_through == 0) {
            return Err(ConsensusError::InvalidField(
                "only a retirement report carries a retirement watermark".into(),
            ));
        }
        if self.reserved_frame != [0; 66] || self.reserved != [0; 119] {
            return Err(ConsensusError::InvalidField(
                "consumer session heartbeat reserved bytes must be zero".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_round_trip_and_truncation() {
        let session = ConsumerSession {
            client_id: u128::MAX,
            session: u64::MAX,
        };
        let encoded = session.to_bytes();
        assert_eq!(encoded.len(), ConsumerSession::ENCODED_SIZE);
        assert_eq!(
            ConsumerSession::decode(&encoded).unwrap(),
            (session, encoded.len())
        );
        for length in 0..encoded.len() {
            assert!(ConsumerSession::decode(&encoded[..length]).is_err());
        }
        assert!(ConsumerSession::decode(&[0; ConsumerSession::ENCODED_SIZE]).is_err());
    }

    fn heartbeat() -> ConsumerSessionHeartbeatHeader {
        ConsumerSessionHeartbeatHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 1,
            size: 0,
            view: 0,
            release: 0,
            command: Command::ConsumerSessionHeartbeat,
            replica: 0,
            reserved_frame: [0; 66],
            incomplete: 0,
            reserved: [0; 119],
            retired_through: 0,
        }
    }

    #[test]
    fn given_one_zero_identity_field_when_decoding_a_session_should_refuse() {
        for (client_id, session) in [(0, 1), (1, 0)] {
            let encoded = ConsumerSession { client_id, session }.to_bytes();
            assert!(
                matches!(
                    ConsumerSession::decode(&encoded),
                    Err(WireError::Validation(_))
                ),
                "client {client_id} session {session}"
            );
        }
    }

    #[test]
    fn given_a_heartbeat_header_when_read_as_a_consensus_header_should_report_its_own_frame() {
        let mut header = heartbeat();
        header.size = u32::try_from(HEADER_SIZE + 2 * ConsumerSession::ENCODED_SIZE).unwrap();
        assert_eq!(header.command(), Command::ConsumerSessionHeartbeat);
        assert_eq!(header.size(), 304);

        for command in [
            Command::ConsumerSessionHeartbeat,
            Command::SessionRetirementProgress,
        ] {
            assert!(
                ConsumerSessionHeartbeatHeader::accepts(command),
                "{command:?}"
            );
        }
        header.command = Command::Commit;
        assert!(!ConsumerSessionHeartbeatHeader::accepts(header.command));
        assert!(matches!(
            header.validate(),
            Err(ConsensusError::InvalidCommand { .. })
        ));
    }

    #[test]
    fn heartbeat_rejects_unbounded_or_partial_batches() {
        let mut header = heartbeat();
        for count in [0, 1, MAX_CONSUMER_SESSIONS_PER_HEARTBEAT] {
            header.size =
                u32::try_from(HEADER_SIZE + count * ConsumerSession::ENCODED_SIZE).unwrap();
            assert!(header.validate().is_ok());
            header.seal();
            assert!(header.verify_frame().is_ok());
        }
        for size in [
            0,
            HEADER_SIZE + 1,
            HEADER_SIZE + (MAX_CONSUMER_SESSIONS_PER_HEARTBEAT + 1) * ConsumerSession::ENCODED_SIZE,
        ] {
            header.size = u32::try_from(size).unwrap();
            assert!(header.validate().is_err());
        }
        header.size = u32::try_from(HEADER_SIZE).unwrap();
        header.incomplete = 1;
        assert!(header.validate().is_ok());
        header.incomplete = 2;
        assert!(header.validate().is_err());
        header.incomplete = 0;
        header.release = 1;
        assert!(header.validate().is_err());
        header.release = 0;
        header.reserved[0] = 1;
        assert!(header.validate().is_err());
        header.reserved[0] = 0;
        header.reserved_frame[0] = 1;
        assert!(header.validate().is_err());
        header.reserved_frame[0] = 0;
        header.retired_through = 1;
        assert!(header.validate().is_err());
        header.command = Command::SessionRetirementProgress;
        assert!(header.validate().is_ok());
        header.seal();
        assert!(header.verify_frame().is_ok());
        header.retired_through += 1;
        assert!(header.verify_frame().is_err());
        header.retired_through = 0;
        assert!(header.validate().is_err());
    }
}
