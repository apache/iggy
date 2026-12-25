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
use crate::primitives::partition_status::PartitionStatusEntry;
use bytemuck::{CheckedBitPattern, NoUninit};
use std::mem::offset_of;

/// Step of a partition primary move in a [`PrimaryRebalanceHeader`] exchange. Each probe kind is
/// answered by the reply kind after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(u8)]
pub enum PrimaryRebalanceKind {
    /// Metadata primary to a node: a probe whose body can carry partition status reports. It
    /// advertises the metadata commit and the quorum evidence.
    MetadataProbe = 0,
    /// Answer to a `MetadataProbe`: whether the node is ready and can tier topics, with its own
    /// partition status reports in the body.
    MetadataReply = 1,
    /// Coordinator to the move target: whether it holds the partition prefix up to the source's
    /// `commit`.
    PartitionProbe = 2,
    /// Answer to a `PartitionProbe`.
    PartitionReply = 3,
    /// Coordinator to the current partition primary, the source: capture the commit point for a
    /// move.
    SourceProbe = 4,
    /// Answer to a `SourceProbe`, with the source's `commit_max` in `commit`.
    SourceReply = 5,
    /// Coordinator to the source: the grant to hand the partition primary to `target`.
    PrimaryTransfer = 6,
}

/// Same-release rebalance exchange, always routed through the metadata owner.
///
/// A metadata probe or reply may carry a body of [`PartitionStatusEntry`]
/// records, covered by `checksum_body`; every other kind is header-only.
///
/// `view` identifies the metadata coordinator's view, while `partition_view`
/// belongs to the probed partition. A ready reply only supplies evidence to the
/// coordinator. A `PrimaryTransfer` from the metadata primary of `view` grants
/// the source primary of `partition_view` a handoff to `target`. Ingress must
/// authenticate `replica`, and the coordinator must correlate the nonce and
/// history fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct PrimaryRebalanceHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body of partition status entries. Zero when the frame is header-only:
    /// `validate` refuses any other value then.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`], plus whole [`PartitionStatusEntry`] records on
    /// the two metadata kinds.
    pub size: u32,
    /// View of the metadata coordinator.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::PrimaryRebalance`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the sending node. Ingress must authenticate it.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero: `validate` refuses a nonzero byte.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster. The
    /// partition kinds name the epoch of the probed partition's group.
    pub configuration_epoch: u64,
    /// Exchange id, nonzero, minted by the coordinator and echoed by the reply.
    pub nonce: u128,
    /// Packed stream, topic and partition key of the partition that moves. Zero in the metadata
    /// kinds.
    pub namespace: u64,
    /// Revision that created the partition, which names its incarnation. Nonzero in the partition
    /// kinds, zero in the metadata kinds.
    pub created_revision: u64,
    /// `MetadataProbe`: the metadata primary's applied frontier. `SourceReply`: the source's
    /// `commit_max`, which the `PartitionProbe` and the grant carry on. Zero in a `MetadataReply`.
    pub commit: u64,
    /// Metadata primary's quorum-evidence age when the answer to its previous probe of the peer
    /// arrived, or `NO_QUORUM_EVIDENCE`. Zero also stands for evidence newer than that answer.
    /// The peer adds the time since it received that previous probe, which bounds the age of the
    /// evidence when this probe arrives.
    pub quorum_age_ns: u64,
    /// View of the partition's group. Zero in the metadata kinds.
    pub partition_view: u32,
    /// Step of the exchange.
    pub kind: PrimaryRebalanceKind,
    /// 0 or 1. A reply sets 1 when the sender is ready for its part of the move. Probes and grants
    /// send 0.
    pub ready: u8,
    /// The replica a `PrimaryTransfer` hands off to. Zero in every other kind.
    pub target: u8,
    /// On a `MetadataReply`, 1 when the replying node can tier topics. Zero in
    /// every other kind.
    ///
    /// Taken from the head of `reserved`, which every release requires to be
    /// zero, so two releases that disagree on this byte fail closed. A node
    /// that predates it sends zero, which reads as not ready. A primary that
    /// predates it drops a reply that sets it as a reserved-byte violation,
    /// and that primary admits no tiered topic whatever its peers report.
    pub tiered_storage_ready: u8,
    /// Bytes 184..256. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 72],
}

const _: () = {
    assert!(size_of::<PrimaryRebalanceHeader>() == HEADER_SIZE);
    assert!(offset_of!(PrimaryRebalanceHeader, target) == 182);
    assert!(offset_of!(PrimaryRebalanceHeader, tiered_storage_ready) == 183);
    assert!(offset_of!(PrimaryRebalanceHeader, reserved) == 184);
};

impl PrimaryRebalanceHeader {
    /// [`Self::quorum_age_ns`] of a frame without quorum evidence. Every kind except
    /// `MetadataProbe` must carry it.
    pub const NO_QUORUM_EVIDENCE: u64 = u64::MAX;
}

impl ConsensusHeader for PrimaryRebalanceHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::PrimaryRebalance;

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

    #[expect(
        clippy::cast_possible_truncation,
        reason = "HEADER_SIZE is fixed at 256 bytes"
    )]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Self::COMMAND {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: self.command,
            });
        }
        let carries_status = matches!(
            self.kind,
            PrimaryRebalanceKind::MetadataProbe | PrimaryRebalanceKind::MetadataReply
        );
        let body_len = (self.size as usize).checked_sub(HEADER_SIZE);
        if !body_len.is_some_and(|len| {
            len == 0 || (carries_status && len.is_multiple_of(PartitionStatusEntry::ENCODED_SIZE))
        }) {
            return Err(ConsensusError::InvalidSize {
                expected: HEADER_SIZE as u32,
                found: self.size,
            });
        }
        if (body_len == Some(0) && self.checksum_body != 0) || self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "primary rebalance body checksum and release must be zero".into(),
            ));
        }
        if self.reserved_frame != [0; 58] || self.reserved != [0; 72] {
            return Err(ConsensusError::InvalidField(
                "primary rebalance reserved bytes must be zero".into(),
            ));
        }
        if self.nonce == 0 {
            return Err(ConsensusError::InvalidField(
                "primary rebalance nonce must be nonzero".into(),
            ));
        }
        if self.ready > 1
            || (self.ready != 0
                && matches!(
                    self.kind,
                    PrimaryRebalanceKind::MetadataProbe
                        | PrimaryRebalanceKind::PartitionProbe
                        | PrimaryRebalanceKind::SourceProbe
                        | PrimaryRebalanceKind::PrimaryTransfer
                ))
        {
            return Err(ConsensusError::InvalidField(
                "primary rebalance probes and grants cannot be ready; replies require 0 or 1"
                    .into(),
            ));
        }
        if self.tiered_storage_ready > 1
            || (self.tiered_storage_ready != 0 && self.kind != PrimaryRebalanceKind::MetadataReply)
        {
            return Err(ConsensusError::InvalidField(
                "only a metadata reply can report tiered storage readiness, as 0 or 1".into(),
            ));
        }
        if self.kind != PrimaryRebalanceKind::PrimaryTransfer && self.target != 0 {
            return Err(ConsensusError::InvalidField(
                "only a primary rebalance grant names a target".into(),
            ));
        }
        if self.kind != PrimaryRebalanceKind::MetadataProbe
            && self.quorum_age_ns != Self::NO_QUORUM_EVIDENCE
        {
            return Err(ConsensusError::InvalidField(
                "only a metadata probe can advertise quorum evidence".into(),
            ));
        }
        if self.kind == PrimaryRebalanceKind::MetadataReply && self.commit != 0 {
            return Err(ConsensusError::InvalidField(
                "metadata reply cannot advertise a commit".into(),
            ));
        }
        match self.kind {
            PrimaryRebalanceKind::MetadataProbe | PrimaryRebalanceKind::MetadataReply => {
                if self.namespace != 0 || self.created_revision != 0 || self.partition_view != 0 {
                    return Err(ConsensusError::InvalidField(
                        "primary rebalance metadata exchange cannot carry partition fields".into(),
                    ));
                }
            }
            PrimaryRebalanceKind::PartitionProbe
            | PrimaryRebalanceKind::PartitionReply
            | PrimaryRebalanceKind::SourceProbe
            | PrimaryRebalanceKind::SourceReply
            | PrimaryRebalanceKind::PrimaryTransfer => {
                if self.created_revision == 0 {
                    return Err(ConsensusError::InvalidField(
                        "primary rebalance partition revision must be nonzero".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aligned_vec::{AVec, ConstAlign};

    fn header(kind: PrimaryRebalanceKind) -> PrimaryRebalanceHeader {
        let partition = matches!(
            kind,
            PrimaryRebalanceKind::PartitionProbe
                | PrimaryRebalanceKind::PartitionReply
                | PrimaryRebalanceKind::SourceProbe
                | PrimaryRebalanceKind::SourceReply
                | PrimaryRebalanceKind::PrimaryTransfer
        );
        PrimaryRebalanceHeader {
            checksum: 0,
            checksum_body: 0,
            cluster: 7,
            size: u32::try_from(HEADER_SIZE).unwrap(),
            view: 11,
            release: 0,
            command: Command::PrimaryRebalance,
            replica: 2,
            reserved_frame: [0; 58],
            configuration_epoch: 0,
            nonce: u128::MAX,
            namespace: if partition { 17 } else { 0 },
            created_revision: u64::from(partition),
            commit: if partition { 23 } else { 0 },
            quorum_age_ns: PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE,
            partition_view: if partition { 5 } else { 0 },
            kind,
            ready: 0,
            target: u8::from(kind == PrimaryRebalanceKind::PrimaryTransfer),
            tiered_storage_ready: 0,
            reserved: [0; 72],
        }
    }

    #[test]
    fn given_a_status_body_when_validating_should_admit_it_only_on_metadata_exchanges() {
        let with_body = |kind, body: usize| {
            let mut header = header(kind);
            header.size = u32::try_from(HEADER_SIZE + body).unwrap();
            header.checksum_body = u128::from(body != 0);
            header
        };
        let entry = PartitionStatusEntry::ENCODED_SIZE;
        for kind in [
            PrimaryRebalanceKind::MetadataProbe,
            PrimaryRebalanceKind::MetadataReply,
        ] {
            assert!(with_body(kind, 0).validate().is_ok(), "{kind:?}");
            assert!(with_body(kind, 3 * entry).validate().is_ok(), "{kind:?}");
            assert!(with_body(kind, entry + 1).validate().is_err(), "{kind:?}");
        }
        for kind in [
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            assert!(with_body(kind, entry).validate().is_err(), "{kind:?}");
        }
        let mut empty = header(PrimaryRebalanceKind::MetadataReply);
        empty.checksum_body = 1;
        assert!(empty.validate().is_err(), "no body, no body checksum");
        let mut short = header(PrimaryRebalanceKind::MetadataReply);
        short.size = u32::try_from(HEADER_SIZE - 1).unwrap();
        assert!(short.validate().is_err());
    }

    #[test]
    fn given_a_rebalance_header_when_read_as_a_consensus_header_should_report_its_own_frame() {
        let mut probe = header(PrimaryRebalanceKind::MetadataProbe);
        probe.size = u32::try_from(HEADER_SIZE + 2 * PartitionStatusEntry::ENCODED_SIZE).unwrap();

        assert_eq!(probe.command(), Command::PrimaryRebalance);
        assert_eq!(probe.size(), 392);
    }

    #[test]
    fn given_rebalance_phases_when_encoded_should_preserve_the_fixed_layout_and_seal() {
        assert_eq!(offset_of!(PrimaryRebalanceHeader, nonce), 128);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, namespace), 144);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, created_revision), 152);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, commit), 160);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, quorum_age_ns), 168);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, partition_view), 176);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, kind), 180);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, ready), 181);
        assert_eq!(offset_of!(PrimaryRebalanceHeader, target), 182);
        assert_eq!(
            offset_of!(PrimaryRebalanceHeader, tiered_storage_ready),
            183
        );
        assert_eq!(offset_of!(PrimaryRebalanceHeader, reserved), 184);
        assert_eq!(size_of::<PrimaryRebalanceHeader>(), HEADER_SIZE);
        for kind in [
            PrimaryRebalanceKind::MetadataProbe,
            PrimaryRebalanceKind::MetadataReply,
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            for ready in 0..=1 {
                let mut original = header(kind);
                original.ready = ready;
                original.seal();
                let decoded = bytemuck::checked::try_from_bytes::<PrimaryRebalanceHeader>(
                    bytemuck::bytes_of(&original),
                )
                .unwrap();
                assert_eq!(*decoded, original);
                decoded.verify_frame().unwrap();
                let is_reply = matches!(
                    kind,
                    PrimaryRebalanceKind::MetadataReply
                        | PrimaryRebalanceKind::PartitionReply
                        | PrimaryRebalanceKind::SourceReply
                );
                assert_eq!(decoded.validate().is_ok(), ready == 0 || is_reply);
            }
        }
    }

    #[test]
    fn given_tiered_storage_readiness_when_encoded_should_round_trip_only_on_a_metadata_reply() {
        for kind in [
            PrimaryRebalanceKind::MetadataProbe,
            PrimaryRebalanceKind::MetadataReply,
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            for tiered_storage_ready in 0..=2 {
                let mut original = header(kind);
                original.tiered_storage_ready = tiered_storage_ready;
                original.seal();
                let bytes = bytemuck::bytes_of(&original);
                assert_eq!(bytes[183], tiered_storage_ready);
                let decoded =
                    bytemuck::checked::try_from_bytes::<PrimaryRebalanceHeader>(bytes).unwrap();
                assert_eq!(decoded.tiered_storage_ready, tiered_storage_ready);
                assert_eq!(*decoded, original);
                decoded.verify_frame().unwrap();
                assert_eq!(
                    decoded.validate().is_ok(),
                    tiered_storage_ready == 0
                        || (tiered_storage_ready == 1
                            && kind == PrimaryRebalanceKind::MetadataReply),
                    "{kind:?} {tiered_storage_ready}"
                );
            }
        }
    }

    #[test]
    fn given_metadata_quorum_evidence_when_encoded_should_preserve_commit_and_age() {
        for age in [
            0,
            1,
            8_000_000_000,
            PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE,
        ] {
            let mut probe = header(PrimaryRebalanceKind::MetadataProbe);
            probe.commit = 13;
            probe.quorum_age_ns = age;
            probe.seal();
            let decoded = bytemuck::checked::try_from_bytes::<PrimaryRebalanceHeader>(
                bytemuck::bytes_of(&probe),
            )
            .unwrap();
            decoded.validate().unwrap();
            decoded.verify_frame().unwrap();
            assert_eq!(*decoded, probe);
        }
        for kind in [
            PrimaryRebalanceKind::MetadataReply,
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            let mut invalid = header(kind);
            invalid.quorum_age_ns = 0;
            assert!(invalid.validate().is_err(), "{kind:?}");
        }
        let mut invalid = header(PrimaryRebalanceKind::MetadataReply);
        invalid.commit = 1;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn given_a_rebalance_frame_when_fields_are_corrupt_should_reject_before_use() {
        let mut valid = header(PrimaryRebalanceKind::PartitionReply);
        valid.ready = 1;
        valid.seal();
        let mut bytes: AVec<u8, ConstAlign<16>> = AVec::new(16);
        bytes.extend_from_slice(bytemuck::bytes_of(&valid));
        for offset in [32, 52, 61, 128, 144, 152, 160, 168, 176, 180, 181, 182, 183] {
            bytes[offset] ^= 1;
            let corrupted =
                bytemuck::checked::try_from_bytes::<PrimaryRebalanceHeader>(&bytes).unwrap();
            assert!(corrupted.verify_frame().is_err(), "offset {offset}");
            bytes[offset] ^= 1;
        }
        for kind in 7..=u8::MAX {
            bytes[offset_of!(PrimaryRebalanceHeader, kind)] = kind;
            assert!(bytemuck::checked::try_from_bytes::<PrimaryRebalanceHeader>(&bytes).is_err());
        }
    }

    #[test]
    fn given_a_rebalance_frame_when_envelope_or_phase_fields_are_invalid_should_reject() {
        let valid = header(PrimaryRebalanceKind::PartitionReply);
        for change in [
            |value: &mut PrimaryRebalanceHeader| value.command = Command::Commit,
            |value: &mut PrimaryRebalanceHeader| {
                value.size = u32::try_from(HEADER_SIZE - 1).unwrap();
            },
            |value: &mut PrimaryRebalanceHeader| {
                value.size = u32::try_from(HEADER_SIZE + 1).unwrap();
            },
            |value: &mut PrimaryRebalanceHeader| value.size = u32::MAX,
            |value: &mut PrimaryRebalanceHeader| value.checksum_body = 1,
            |value: &mut PrimaryRebalanceHeader| value.release = 1,
            |value: &mut PrimaryRebalanceHeader| value.reserved_frame[57] = 1,
            |value: &mut PrimaryRebalanceHeader| value.reserved[0] = 1,
            |value: &mut PrimaryRebalanceHeader| value.reserved[71] = 1,
            |value: &mut PrimaryRebalanceHeader| value.tiered_storage_ready = 1,
            |value: &mut PrimaryRebalanceHeader| value.nonce = 0,
            |value: &mut PrimaryRebalanceHeader| value.ready = 2,
            |value: &mut PrimaryRebalanceHeader| value.created_revision = 0,
            |value: &mut PrimaryRebalanceHeader| value.target = 1,
        ] {
            let mut invalid = valid;
            change(&mut invalid);
            invalid.seal();
            invalid.verify_frame().unwrap();
            assert!(invalid.validate().is_err(), "{invalid:?}");
        }
        for kind in [
            PrimaryRebalanceKind::MetadataProbe,
            PrimaryRebalanceKind::MetadataReply,
        ] {
            for change in [
                |value: &mut PrimaryRebalanceHeader| value.namespace = 1,
                |value: &mut PrimaryRebalanceHeader| value.created_revision = 1,
                |value: &mut PrimaryRebalanceHeader| value.partition_view = 1,
            ] {
                let mut invalid = header(kind);
                change(&mut invalid);
                assert!(invalid.validate().is_err(), "{invalid:?}");
            }
        }
        for kind in [
            PrimaryRebalanceKind::PartitionProbe,
            PrimaryRebalanceKind::PartitionReply,
            PrimaryRebalanceKind::SourceProbe,
            PrimaryRebalanceKind::SourceReply,
            PrimaryRebalanceKind::PrimaryTransfer,
        ] {
            let mut invalid = header(kind);
            invalid.created_revision = 0;
            assert!(invalid.validate().is_err(), "{kind:?}");
        }
    }
}
