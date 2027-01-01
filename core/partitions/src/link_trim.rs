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

//! The trim point of a `geo_link` partition that the peers' holds allow.
//!
//! Metadata commits the truncation of a partition without knowing which
//! partition view asked for it, so a primary that missed a peer's hold can
//! commit one past it. The primary of the current view therefore commits,
//! in the partition's own log, how far the committed truncation may go while
//! the holds it applied stand. A replica removes nothing past that point.
//! The log orders it against every hold the peers stored, so a replica that
//! has not applied a hold has not applied the trim that respects it, and a
//! deposed primary commits no trim at all.

use std::fmt;

use iggy_binary_protocol::RoutedRequestHeader;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;

use crate::IggyPartition;
use crate::state_machine::{
    Applied, CommandEncodeError, CommandKind, MachineCommand, MachineId, MachineRestoreError,
    PartitionStateMachine,
};

#[cfg(test)]
mod tests;

/// The machine's id in snapshots, stable within a storage format.
pub const LINK_TRIM_MACHINE: MachineId = MachineId(9);

/// The command kind of [`TrimLinkedSegments`].
pub const TRIM_LINKED_SEGMENTS: CommandKind = CommandKind(17);

/// `group_id u32 | stored u8 | offset u64`, little-endian.
const HOLD_SIZE: usize = size_of::<u32>() + 1 + size_of::<u64>();

/// Most holds a trim names: one per peer of the cluster.
pub const LINK_TRIM_HOLDS_MAX: usize = 256;

/// Let the removals from a `geo_link` partition reach `up_to`, judged from
/// the holds named in `holds`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrimLinkedSegments {
    /// The offset the removals may reach.
    pub up_to: u64,
    /// The offset each link group stored when the primary judged the trim,
    /// `None` for none. The primary admits the trim only while no hold is
    /// lower or in flight, so the log holds no hold it missed.
    pub holds: Vec<LinkTrimHold>,
}

/// The position of one link group that a trim was judged from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkTrimHold {
    /// The external group id of the link group.
    pub group_id: u32,
    /// The offset it stored, `None` for none.
    pub offset: Option<u64>,
}

impl TrimLinkedSegments {
    /// The command payload: `up_to u64`, then each hold.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(size_of::<u64>() + self.holds.len() * HOLD_SIZE);
        payload.extend_from_slice(&self.up_to.to_le_bytes());
        for hold in &self.holds {
            payload.extend_from_slice(&hold.group_id.to_le_bytes());
            payload.push(u8::from(hold.offset.is_some()));
            payload.extend_from_slice(&hold.offset.unwrap_or_default().to_le_bytes());
        }
        payload
    }
}

impl TryFrom<&[u8]> for TrimLinkedSegments {
    type Error = TrimDecodeError;

    fn try_from(payload: &[u8]) -> Result<Self, Self::Error> {
        let error = TrimDecodeError {
            length: payload.len(),
        };
        let (up_to, mut rest) = payload.split_first_chunk::<8>().ok_or(error)?;
        if !rest.len().is_multiple_of(HOLD_SIZE) || rest.len() / HOLD_SIZE > LINK_TRIM_HOLDS_MAX {
            return Err(error);
        }
        let mut holds = Vec::with_capacity(rest.len() / HOLD_SIZE);
        while let Some((group_id, tail)) = rest.split_first_chunk::<4>() {
            let (&stored, tail) = tail.split_first().ok_or(error)?;
            let (offset, tail) = tail.split_first_chunk::<8>().ok_or(error)?;
            let offset = u64::from_le_bytes(*offset);
            holds.push(LinkTrimHold {
                group_id: u32::from_le_bytes(*group_id),
                offset: match (stored, offset) {
                    (0, 0) => None,
                    (1, offset) => Some(offset),
                    _ => return Err(error),
                },
            });
            rest = tail;
        }
        Ok(Self {
            up_to: u64::from_le_bytes(*up_to),
            holds,
        })
    }
}

/// A command payload that is not a [`TrimLinkedSegments`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrimDecodeError {
    /// Bytes in the payload.
    pub length: usize,
}

impl fmt::Display for TrimDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "link trim of {} bytes is malformed", self.length)
    }
}

impl std::error::Error for TrimDecodeError {}

/// How far the removals from a `geo_link` partition may reach, monotone for
/// the life of the partition incarnation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinkTrim {
    trim_point: Option<u64>,
}

impl LinkTrim {
    /// The offset the removals may reach, `None` before the first trim.
    #[must_use]
    pub const fn trim_point(&self) -> Option<u64> {
        self.trim_point
    }
}

impl PartitionStateMachine for LinkTrim {
    fn id(&self) -> MachineId {
        LINK_TRIM_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[TRIM_LINKED_SEGMENTS]
    }

    fn apply(&mut self, _: u64, command: MachineCommand<'_>) -> Applied {
        let Ok(trim) = TrimLinkedSegments::try_from(command.payload) else {
            return Applied::Refused;
        };
        // A lower trim, as a retry across a view change can commit, keeps
        // the point: what left a replica cannot come back.
        self.trim_point = Some(
            self.trim_point
                .map_or(trim.up_to, |point| point.max(trim.up_to)),
        );
        Applied::Changed
    }

    fn snapshot_size(&self) -> usize {
        usize::from(self.trim_point.is_some()) * size_of::<u64>()
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        if let Some(point) = self.trim_point {
            out.extend_from_slice(&point.to_le_bytes());
        }
    }

    fn holds_state(&self) -> bool {
        self.trim_point.is_some()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        self.trim_point = match snapshot {
            [] => None,
            bytes => Some(u64::from_le_bytes(bytes.try_into().map_err(|_| {
                MachineRestoreError {
                    reason: "a link trim snapshot is empty or eight bytes",
                }
            })?)),
        };
        Ok(())
    }

    fn reset(&mut self) {
        self.trim_point = None;
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// How far the removals from this `geo_link` partition may reach, `None`
    /// before the first trim committed.
    #[must_use]
    pub fn link_trim_point(&self) -> Option<u64> {
        self.state_machine::<LinkTrim>(LINK_TRIM_MACHINE)
            .and_then(LinkTrim::trim_point)
    }

    /// A request committing `trim`, for the primary's `on_request`.
    /// `request` is the caller's own number for it, as for
    /// [`Self::command_request`].
    ///
    /// # Errors
    /// Returns an error when the command exceeds the command size limit.
    pub fn trim_linked_segments_request(
        &self,
        trim: &TrimLinkedSegments,
        request: u64,
    ) -> Result<Message<RoutedRequestHeader>, CommandEncodeError> {
        self.command_request(TRIM_LINKED_SEGMENTS, &trim.encode(), request)
    }
}
