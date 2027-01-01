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

//! Validate the transferred segment chain before an install.

use crate::IggyPartition;
use crate::segment_anchor::SegmentAnchor;
use crate::segment_chain::{ChainRecord, LiveChain, SegmentHashes, SegmentRecord, decode_chain};
use crate::state_transfer::{
    ConsumerOffsetsWire, ConsumerOffsetsWireError, InstallDisposition, PartitionInstallError,
    StagedSegmentMeta, TransferProofs, TransferredChain,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::rc::Rc;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) fn check_install_chain(
        &self,
        commit_op: u64,
        chain_bytes: Option<&[u8]>,
        staged: &[StagedSegmentMeta],
        offsets_wire: &ConsumerOffsetsWire,
        proofs: &TransferProofs,
        isolated_retry: bool,
    ) -> Result<(Option<TransferredChain>, bool, u64), PartitionInstallError> {
        let next_offset = offsets_wire.next_offset;
        let mut chain = chain_bytes
            .map(|bytes| {
                let first_staged = staged
                    .first()
                    .map(|meta| (meta.start_offset, meta.end_offset));
                self.check_transferred_chain(bytes, first_staged, next_offset)
            })
            .transpose()?;
        Self::check_segment_gaps(chain.as_ref(), staged, &proofs.anchors)?;
        if (!proofs.anchors.is_empty()
            || proofs.local_expiry.is_some()
            || (chain.is_none()
                && staged.is_empty()
                && self.expiry_frontier(next_offset).is_some())
            || offsets_wire.reserved_append_offset.is_some()
            || chain.as_ref().is_some_and(|chain| !chain.remote.is_empty()))
            && self
                .protected_install_retry(isolated_retry)
                .is_some_and(|previous| {
                    matches!(previous.recovery.disposition, InstallDisposition::Mutating)
                })
        {
            // A partial swap cannot prove which predecessor or local bytes the
            // protected offer would replace. Keep its WAL and backup for recovery.
            return Err(PartitionInstallError::SwapIo {
                path: self
                    .partition_dir
                    .clone()
                    .ok_or(PartitionInstallError::NoPartitionDir)?,
                source: std::io::Error::other(
                    "cannot verify retention, reserved or remote history during an unfinished swap",
                ),
            });
        }
        self.reserve_transferred_tail(
            commit_op,
            offsets_wire,
            staged,
            chain.as_mut(),
            proofs.local_expiry,
        )?;
        let sealed_tail =
            Self::check_transferred_seals(staged, chain.as_ref(), proofs.sealed_tail)?;
        let plant_empty_tail = self.peer_log().is_none()
            && (sealed_tail || offsets_wire.reserved_append_offset.is_some());
        let size_bytes = Self::checked_install_size(staged, chain.as_ref())?;
        Ok((chain, plant_empty_tail, size_bytes))
    }

    /// Consume every transferred anchor against exactly one forward gap. A
    /// linked batch or remote seal can still prove a gap with its own mark.
    fn check_segment_gaps(
        chain: Option<&TransferredChain>,
        staged: &[StagedSegmentMeta],
        anchors: &[SegmentAnchor],
    ) -> Result<(), PartitionInstallError> {
        let remote = chain
            .into_iter()
            .flat_map(|chain| chain.remote.iter())
            .map(|segment| {
                (
                    segment.start_offset,
                    segment.end_offset,
                    segment.starts_after_gap,
                    None,
                )
            });
        let local = staged
            .iter()
            .map(|meta| (meta.start_offset, meta.end_offset, false, meta.gap_start));
        let mut previous = None;
        let mut anchors = anchors.iter().peekable();
        for (start, end, remote_mark, gap_start) in remote.chain(local) {
            let Some((previous_start, previous_end)) = previous.replace((start, end)) else {
                continue;
            };
            if start == previous_start {
                return Err(PartitionInstallError::DuplicateSegment {
                    start_offset: start,
                });
            }
            let successor = previous_end.checked_add(1);
            if successor != Some(start) {
                let anchored = anchors
                    .next_if(|anchor| anchor.covers(start, previous_start, previous_end))
                    .is_some();
                if !successor.is_some_and(|offset| {
                    offset < start
                        && gap_start.map_or(anchored || remote_mark, |marked| marked == offset)
                }) {
                    return Err(PartitionInstallError::SegmentSetHole {
                        previous_end,
                        next_start: start,
                    });
                }
            }
        }
        if anchors.next().is_some() {
            return Err(ConsumerOffsetsWireError::InvalidSegmentAnchor.into());
        }
        Ok(())
    }

    /// Every installed local seal must have its log. Even a seal that boot
    /// ignores at this checkpoint could become live at a later checkpoint.
    fn check_transferred_seals(
        staged: &[StagedSegmentMeta],
        chain: Option<&TransferredChain>,
        sealed_tail: bool,
    ) -> Result<bool, PartitionInstallError> {
        let Some(chain) = chain else {
            return Ok(staged.is_empty() || sealed_tail);
        };
        let plant_empty_tail = staged
            .last()
            .is_none_or(|tail| chain.live.sealed_record(tail.start_offset).is_some());
        let mut staged = staged.iter().peekable();
        for (seal, remote) in chain.live.seals() {
            if remote {
                continue;
            }
            while staged
                .next_if(|segment| segment.start_offset < seal.start_offset)
                .is_some()
            {}
            let Some(segment) = staged.next_if(|segment| segment.start_offset == seal.start_offset)
            else {
                return Err(PartitionInstallError::MissingSealedSegment {
                    start_offset: seal.start_offset,
                });
            };
            if seal.end_offset != segment.end_offset {
                return Err(PartitionInstallError::SealedSegmentMismatch {
                    start_offset: segment.start_offset,
                    staged_end: segment.end_offset,
                    sealed_end: seal.end_offset,
                });
            }
            let seal_hashes = SegmentHashes {
                blake3: seal.hash,
                crc32c: seal.crc32c,
            };
            if seal.size != segment.size || segment.hashes != Some(seal_hashes) {
                return Err(PartitionInstallError::SealedSegmentBytesMismatch {
                    start_offset: segment.start_offset,
                });
            }
        }
        Ok(plant_empty_tail)
    }

    fn checked_install_size(
        staged: &[StagedSegmentMeta],
        chain: Option<&TransferredChain>,
    ) -> Result<u64, PartitionInstallError> {
        staged
            .iter()
            .map(|segment| segment.size)
            .chain(
                chain
                    .into_iter()
                    .flat_map(|chain| chain.remote.iter().map(|segment| segment.size)),
            )
            .try_fold(0, u64::checked_add)
            .ok_or(PartitionInstallError::SegmentSizeOverflow)
    }

    /// Decode the chain an offer carries and check that it describes this
    /// partition, with its remote segments running up to `first_local`, the
    /// first offset the install holds locally. A segment follows the one
    /// before it at once, or above a gap marked by its record or first batch.
    pub(super) fn check_transferred_chain(
        &self,
        bytes: &[u8],
        first_staged: Option<(u64, u64)>,
        next_offset: u64,
    ) -> Result<TransferredChain, PartitionInstallError> {
        let chain = decode_chain(bytes)
            .ok()
            .filter(|chain| !chain.torn_tail)
            .ok_or(PartitionInstallError::ChainUnreadable)?;
        let created_revision = chain.prefix.created_revision;
        if !self.owns_chain_prefix(&chain.prefix)
            || chain
                .records
                .iter()
                .filter_map(ChainRecord::segment)
                .any(|segment| segment.incarnation != created_revision)
        {
            return Err(PartitionInstallError::ForeignChain {
                recorded: chain.prefix,
            });
        }
        // Validate before trim filtering, which could mistake an inverted range
        // for a retired segment.
        for record in &chain.records {
            if let ChainRecord::Remote(segment) = record {
                let _: u64 = Self::checked_remote_successor(segment)?;
            }
        }
        let live = LiveChain::new(&chain);
        let first_local = first_staged.map_or(next_offset, |(start, _)| start);
        let remote = live.remote_segments();
        let first_start = remote
            .first()
            .map_or(first_local, |first| first.start_offset);
        if let Some(trim_point) = live.trim_point() {
            let first_live = trim_point
                .checked_add(1)
                .filter(|&first_live| next_offset >= first_live)
                .ok_or(PartitionInstallError::FrontierAtOrBelowTrimPoint {
                    next_offset,
                    trim_point,
                })?;
            let first_sealed = live
                .seals()
                .next()
                .map(|(seal, _)| (seal.start_offset, seal.end_offset));
            if let Some((start_offset, end_offset)) = first_sealed
                .into_iter()
                .chain(first_staged)
                .find(|&(start_offset, _)| start_offset <= trim_point)
            {
                return Err(PartitionInstallError::SegmentStartsAtOrBelowTrimPoint {
                    start_offset,
                    end_offset,
                    trim_point,
                });
            }
            if first_start > first_live {
                return Err(PartitionInstallError::ChainFrontAboveTrimPoint {
                    first_start,
                    trim_point,
                });
            }
        }
        if first_staged.is_none()
            && let Some(tail) = remote.last()
            && tail.end_offset.checked_add(1) != Some(next_offset)
        {
            return Err(PartitionInstallError::SegmentSetHole {
                previous_end: tail.end_offset,
                next_start: next_offset,
            });
        }
        Ok(TransferredChain {
            chain,
            live,
            remote: Rc::new(remote),
        })
    }

    fn checked_remote_successor(segment: &SegmentRecord) -> Result<u64, PartitionInstallError> {
        segment
            .end_offset
            .checked_add(1)
            .filter(|_| segment.size > 0 && segment.start_offset <= segment.end_offset)
            .ok_or(PartitionInstallError::InvalidRemoteSegment {
                start_offset: segment.start_offset,
                end_offset: segment.end_offset,
                size: segment.size,
            })
    }
}
