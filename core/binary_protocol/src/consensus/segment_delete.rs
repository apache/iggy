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
use bytemuck::{CheckedBitPattern, NoUninit};

/// Step of a [`SegmentDeleteHeader`] exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(u8)]
pub enum SegmentDeleteKind {
    /// Metadata primary to the partition primary: resolve `segments_count` to an offset.
    Query = 0,
    /// Answer to a `Query`, with the offset in `up_to_offset`.
    Resolved = 1,
    /// Answer to a `Query` that the partition primary could not resolve now. The requester refuses
    /// the client request as transient.
    Retry = 2,
    /// The only offset of the first sealed segment is zero. Older replies
    /// used Resolved(0) for an empty partition, which remains a no-op.
    FirstOffset = 3,
}

/// Resolve a segment count on the partition primary before metadata commits
/// the resulting truncation.
///
/// Replies echo the nonce and history fields;
/// ingress authenticates the replica and the requester correlates the reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct SegmentDeleteHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Zero: the frame is header-only, and `validate` refuses any other value.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// Metadata view of the requester. The reply echoes the query value.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::SegmentDelete`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the sending node.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero: `validate` refuses a nonzero byte.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,
    /// Exchange id, nonzero, minted by the requester and echoed by the reply.
    pub nonce: u128,
    /// Packed stream, topic and partition key of the partition.
    pub namespace: u64,
    /// Revision that created the partition, which names its incarnation. Nonzero.
    pub created_revision: u64,
    /// Lowest committed metadata op that the partition primary needs before it resolves the query.
    pub minimum_metadata_op: u64,
    /// Resolved delete watermark: sealed segments below this offset are removed. Nonzero only in
    /// `Resolved`.
    pub up_to_offset: u64,
    /// Number of oldest segments that the client asked to delete.
    pub segments_count: u32,
    /// Step of the exchange.
    pub kind: SegmentDeleteKind,
    /// Bytes 181..256. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 75],
}

const _: () = assert!(size_of::<SegmentDeleteHeader>() == HEADER_SIZE);

impl ConsensusHeader for SegmentDeleteHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::SegmentDelete;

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

    #[expect(clippy::cast_possible_truncation, reason = "HEADER_SIZE is 256 bytes")]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Self::COMMAND {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: self.command,
            });
        }
        if self.size as usize != HEADER_SIZE {
            return Err(ConsensusError::InvalidSize {
                expected: HEADER_SIZE as u32,
                found: self.size,
            });
        }
        if self.checksum_body != 0
            || self.release != 0
            || self.reserved_frame != [0; 58]
            || self.reserved != [0; 75]
        {
            return Err(ConsensusError::InvalidField(
                "segment delete body checksum, release and reserved bytes must be zero".into(),
            ));
        }
        if self.nonce == 0 || self.created_revision == 0 {
            return Err(ConsensusError::InvalidField(
                "segment delete nonce and revision must be nonzero".into(),
            ));
        }
        if self.kind != SegmentDeleteKind::Resolved && self.up_to_offset != 0 {
            return Err(ConsensusError::InvalidField(
                "only a resolved segment delete can carry an offset".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::offset_of;

    fn header() -> SegmentDeleteHeader {
        SegmentDeleteHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 7,
            size: u32::try_from(HEADER_SIZE).unwrap(),
            view: 0,
            release: 0,
            command: Command::SegmentDelete,
            replica: 2,
            reserved_frame: [0; 58],
            configuration_epoch: 0,
            nonce: 19,
            namespace: 23,
            created_revision: 31,
            minimum_metadata_op: 41,
            up_to_offset: 0,
            segments_count: 3,
            kind: SegmentDeleteKind::Query,
            reserved: [0; 75],
        }
    }

    #[test]
    fn given_segment_delete_exchange_when_encoded_should_preserve_history_and_seal() {
        assert_eq!(offset_of!(SegmentDeleteHeader, nonce), 128);
        for kind in [
            SegmentDeleteKind::Query,
            SegmentDeleteKind::Resolved,
            SegmentDeleteKind::Retry,
            SegmentDeleteKind::FirstOffset,
        ] {
            let mut original = header();
            original.kind = kind;
            original.up_to_offset = if kind == SegmentDeleteKind::Resolved {
                51
            } else {
                0
            };
            original.seal();
            let decoded = bytemuck::checked::try_from_bytes::<SegmentDeleteHeader>(
                bytemuck::bytes_of(&original),
            )
            .unwrap();
            assert_eq!(*decoded, original);
            decoded.validate().unwrap();
            decoded.verify_frame().unwrap();
            let mut corrupted = original;
            corrupted.created_revision += 1;
            assert!(corrupted.verify_frame().is_err());
        }
    }

    #[test]
    fn given_a_segment_delete_header_when_read_as_a_consensus_header_should_report_its_own_frame() {
        let header = header();

        assert_eq!(header.command(), Command::SegmentDelete);
        assert_eq!(header.size(), 256);
    }

    #[test]
    fn given_segment_delete_exchange_when_invalid_should_reject_before_use() {
        for change in [
            |value: &mut SegmentDeleteHeader| value.command = Command::Commit,
            |value: &mut SegmentDeleteHeader| value.size += 1,
            |value: &mut SegmentDeleteHeader| value.checksum_body = 1,
            |value: &mut SegmentDeleteHeader| value.release = 1,
            |value: &mut SegmentDeleteHeader| value.reserved_frame[0] = 1,
            |value: &mut SegmentDeleteHeader| value.reserved[0] = 1,
            |value: &mut SegmentDeleteHeader| value.nonce = 0,
            |value: &mut SegmentDeleteHeader| value.created_revision = 0,
            |value: &mut SegmentDeleteHeader| value.up_to_offset = 1,
        ] {
            let mut invalid = header();
            change(&mut invalid);
            assert!(invalid.validate().is_err(), "{invalid:?}");
        }
    }
}
