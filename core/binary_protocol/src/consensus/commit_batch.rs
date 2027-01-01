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

//! Body entries of the batched `Commit` and `CommitReply` frames.
//!
//! A frame carries `cluster`, the sending node and the entry count once in its
//! header. Its body is `entry_count` fixed-size entries, one per group.

use super::ConsensusError;
use super::header::HEADER_SIZE;
use bytemuck::{Pod, Zeroable};

/// The largest frame of one batch: 64 MiB.
pub const COMMIT_BATCH_FRAME_MAX: usize = 1 << 26;

/// Most `Commit` entries one frame holds.
pub const COMMIT_BATCH_ENTRIES_MAX: usize =
    (COMMIT_BATCH_FRAME_MAX - HEADER_SIZE) / size_of::<CommitEntry>();

/// Most `CommitReply` entries one frame holds. Not below
/// [`COMMIT_BATCH_ENTRIES_MAX`], so a node that fits its Commits in one frame
/// also fits its replies.
pub const COMMIT_REPLY_BATCH_ENTRIES_MAX: usize =
    (COMMIT_BATCH_FRAME_MAX - HEADER_SIZE) / size_of::<CommitReplyEntry>();

const _: () = assert!(COMMIT_REPLY_BATCH_ENTRIES_MAX >= COMMIT_BATCH_ENTRIES_MAX);

/// Why a primary sent a `Commit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum HeartbeatState {
    /// A heartbeat of a busy group. The backups wait the busy timeout.
    Busy = 0,
    /// A heartbeat of an idle group. The backups wait the idle timeout.
    Idle = 1,
    /// A `Commit` sent right after the commit point moved.
    Eager = 2,
}

impl TryFrom<u8> for HeartbeatState {
    type Error = u8;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Busy),
            1 => Ok(Self::Idle),
            2 => Ok(Self::Eager),
            unknown => Err(unknown),
        }
    }
}

/// One group's `Commit` in a batch. 48 bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct CommitEntry {
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Commit point that the primary announces for this group.
    pub commit: u64,
    /// Monotonic heartbeat stamp of the primary. A backup echoes it in its [`CommitReplyEntry`],
    /// which proves that the backup still answers.
    pub timestamp_monotonic: u64,
    /// View of the primary in this group.
    pub view: u32,
    /// A [`HeartbeatState`]. Raw, so the receiver rejects an unknown value in
    /// this entry alone.
    pub heartbeat_state: u8,
    /// Member index of the sender in this group.
    pub replica: u8,
    /// Zero padding to 40 bytes.
    pub reserved: [u8; 2],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,
}
const _: () = assert!(size_of::<CommitEntry>() == 48);

impl CommitEntry {
    /// Build an entry with zero reserved bytes. `heartbeat_state` is stored as its raw byte.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per field of the wire entry"
    )]
    pub const fn new(
        group: u64,
        partition_incarnation: u64,
        view: u32,
        commit: u64,
        timestamp_monotonic: u64,
        heartbeat_state: HeartbeatState,
        replica: u8,
        configuration_epoch: u64,
    ) -> Self {
        Self {
            group,
            partition_incarnation,
            commit,
            timestamp_monotonic,
            view,
            heartbeat_state: heartbeat_state as u8,
            replica,
            reserved: [0; 2],
            configuration_epoch,
        }
    }

    /// # Errors
    /// The raw byte when it names no [`HeartbeatState`].
    pub fn heartbeat_state(&self) -> Result<HeartbeatState, u8> {
        HeartbeatState::try_from(self.heartbeat_state)
    }
}

/// One group's `CommitReply` in a batch. 40 bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct CommitReplyEntry {
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Echo of the [`CommitEntry::timestamp_monotonic`] that this entry answers.
    pub timestamp_monotonic: u64,
    /// View of the backup in this group.
    pub view: u32,
    /// Member index of the sender in this group.
    pub replica: u8,
    /// Bit 0, [`Self::STORAGE_RECOVERING`]: the sender may hold less than it
    /// acknowledged and takes no primaryship handoff. Bit 1,
    /// [`Self::ACKS_FENCED`]: the sender voted in a higher view of this group
    /// and acknowledges nothing in this one, so it keeps no write quorum of
    /// the group alive, and a leaving or overloaded primary does not hand it
    /// this partition. Other partitions can still go to it.
    /// Bit 2, [`Self::LEAVING`], excludes the sender from primary handoff.
    /// Bit 3, [`Self::COPY_UNAVAILABLE`], excludes a partition copy from in-sync reports.
    pub flags: u8,
    /// Zero: [`Self::validate`] refuses a nonzero byte.
    pub reserved: [u8; 2],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,
}
const _: () = {
    assert!(size_of::<CommitReplyEntry>() == 40);
    assert!(std::mem::offset_of!(CommitReplyEntry, flags) == 29);
};

impl CommitReplyEntry {
    /// See [`Self::flags`].
    pub const STORAGE_RECOVERING: u8 = 1;
    /// See [`Self::flags`].
    pub const ACKS_FENCED: u8 = 1 << 1;
    /// The sender declines a handoff, including under overload or primary probation.
    pub const LEAVING: u8 = 1 << 2;
    /// The partition copy cannot confirm its history or its node is shutting down.
    pub const COPY_UNAVAILABLE: u8 = 1 << 3;

    /// Build an entry with no flags and zero reserved bytes.
    #[must_use]
    pub const fn new(
        group: u64,
        partition_incarnation: u64,
        view: u32,
        timestamp_monotonic: u64,
        replica: u8,
        configuration_epoch: u64,
    ) -> Self {
        Self {
            group,
            partition_incarnation,
            timestamp_monotonic,
            view,
            replica,
            flags: 0,
            reserved: [0; 2],
            configuration_epoch,
        }
    }

    /// Every flag bit this build understands.
    pub const FLAGS_KNOWN: u8 =
        Self::STORAGE_RECOVERING | Self::ACKS_FENCED | Self::LEAVING | Self::COPY_UNAVAILABLE;

    /// Whether the partition copy is unavailable. See [`Self::flags`].
    #[must_use]
    pub const fn copy_unavailable(&self) -> bool {
        self.flags & Self::COPY_UNAVAILABLE != 0
    }

    /// Whether the sender declines handoff. See [`Self::flags`].
    #[must_use]
    pub const fn leaving(&self) -> bool {
        self.flags & Self::LEAVING != 0
    }

    /// Whether the sender is in storage recovery. See [`Self::flags`].
    #[must_use]
    pub const fn storage_recovering(&self) -> bool {
        self.flags & Self::STORAGE_RECOVERING != 0
    }

    /// Whether the sender acknowledges nothing in this view. See [`Self::flags`].
    #[must_use]
    pub const fn acks_fenced(&self) -> bool {
        self.flags & Self::ACKS_FENCED != 0
    }

    /// Refuse a flag bit this build cannot read and nonzero reserved bytes, as
    /// a later field there may carry a claim that must not be read past.
    ///
    /// # Errors
    /// [`ConsensusError::InvalidField`] naming the offending bits.
    pub fn validate(&self) -> Result<(), ConsensusError> {
        if self.flags & !Self::FLAGS_KNOWN != 0 || self.reserved != [0; 2] {
            return Err(ConsensusError::InvalidField(format!(
                "commit_reply: unknown flag bits {:#04x} or reserved bytes {:?}",
                self.flags & !Self::FLAGS_KNOWN,
                self.reserved
            )));
        }
        Ok(())
    }
}

/// The entries of a batch body. A trailing partial entry is ignored, so
/// callers check the size against the header count first.
pub fn batch_entries<E: Pod>(body: &[u8]) -> impl Iterator<Item = E> + '_ {
    body.chunks_exact(size_of::<E>())
        .map(bytemuck::pod_read_unaligned)
}

/// Frame size of a batch of `count` entries of type `E`, `None` above the
/// frame limit.
#[must_use]
pub fn batch_frame_size<E>(count: usize) -> Option<u32> {
    let size = count
        .checked_mul(size_of::<E>())?
        .checked_add(HEADER_SIZE)?;
    if size > COMMIT_BATCH_FRAME_MAX {
        return None;
    }
    u32::try_from(size).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_commit_reply_entry_when_validating_should_refuse_unknown_flags_and_reserved_bytes() {
        let valid = CommitReplyEntry::new(7, 1, 2, 3, 1, 0);
        assert_eq!(valid.validate(), Ok(()));
        let flagged = CommitReplyEntry {
            flags: CommitReplyEntry::FLAGS_KNOWN,
            ..valid
        };
        assert_eq!(flagged.validate(), Ok(()));
        for bit in 4..u8::BITS {
            let unknown = CommitReplyEntry {
                flags: 1 << bit,
                ..valid
            };
            assert!(unknown.validate().is_err(), "flag bit {bit}");
        }
        for reserved in [[1, 0], [0, 1]] {
            assert!(CommitReplyEntry { reserved, ..valid }.validate().is_err());
        }
    }

    #[test]
    fn given_one_flag_bit_when_reading_a_commit_reply_entry_should_report_only_that_flag() {
        let entry = CommitReplyEntry::new(7, 1, 2, 3, 1, 0);
        for (flags, expected) in [
            (0b0001, (true, false, false, false)),
            (0b0010, (false, true, false, false)),
            (0b0100, (false, false, true, false)),
            (0b1000, (false, false, false, true)),
        ] {
            let flagged = CommitReplyEntry { flags, ..entry };
            assert_eq!(
                (
                    flagged.storage_recovering(),
                    flagged.acks_fenced(),
                    flagged.leaving(),
                    flagged.copy_unavailable()
                ),
                expected,
                "flags {flags:#06b}"
            );
            assert_eq!(flagged.validate(), Ok(()), "flags {flags:#06b}");
        }
    }

    #[test]
    fn given_every_state_byte_when_decoding_should_accept_only_the_three_states() {
        for byte in 0..=u8::MAX {
            let state = HeartbeatState::try_from(byte);
            match byte {
                0..=2 => assert_eq!(state.map(|state| state as u8), Ok(byte)),
                _ => assert_eq!(state, Err(byte)),
            }
        }
    }

    #[test]
    fn given_entries_when_encoded_should_round_trip_through_the_body() {
        let entries = [
            CommitEntry::new(1, 2, 3, 4, 5, HeartbeatState::Idle, 1, 0),
            CommitEntry::new(6, 0, 7, 8, 9, HeartbeatState::Eager, 2, 3),
        ];
        let body: Vec<u8> = bytemuck::cast_slice(&entries).to_vec();
        let decoded: Vec<CommitEntry> = batch_entries(&body).collect();
        assert_eq!(decoded, entries);
    }

    #[test]
    fn given_the_frame_limit_when_sizing_should_refuse_one_entry_past_it() {
        assert!(batch_frame_size::<CommitEntry>(COMMIT_BATCH_ENTRIES_MAX).is_some());
        assert!(batch_frame_size::<CommitEntry>(COMMIT_BATCH_ENTRIES_MAX + 1).is_none());
        assert_eq!(COMMIT_BATCH_ENTRIES_MAX, 1_398_096);
    }

    #[test]
    fn given_the_reply_frame_limit_when_sizing_should_refuse_one_entry_past_it() {
        assert_eq!(COMMIT_REPLY_BATCH_ENTRIES_MAX, 1_677_715);
        assert_eq!(
            batch_frame_size::<CommitReplyEntry>(COMMIT_REPLY_BATCH_ENTRIES_MAX),
            Some(64 * 1024 * 1024 - 8)
        );
        assert_eq!(
            batch_frame_size::<CommitReplyEntry>(COMMIT_REPLY_BATCH_ENTRIES_MAX + 1),
            None
        );
    }
}
