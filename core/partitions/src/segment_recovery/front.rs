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

//! The front of a recovered log: where it starts once boot serves it, and
//! whether the chain file accounts for it.

use std::collections::BTreeMap;

use super::{PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment};
use crate::segment_chain::{Chain, ChainRecord, SegmentRecord};
use journal::partition_journal::SegmentPosition;

/// Where the log starts once boot serves it: at the first planned segment,
/// or, with none, at the offset after the WAL `checkpoint`, where boot plants
/// the active segment.
pub(super) fn planned_front(
    planned: &[PlannedSegment],
    checkpoint: Option<SegmentPosition>,
) -> Option<u64> {
    planned.first().map_or_else(
        || checkpoint.map(|checkpoint| checkpoint.next_offset),
        |first| Some(first.segment.start_offset),
    )
}

/// Refuse a log that starts at `front` when the chain does not account for
/// it: more than one offset above its `trim_point`, or above the segment
/// `first_sealed` that it records as sealed, see [`LiveRecords`].
pub(super) fn check_front(
    identity: PartitionIdentity<'_>,
    trim_point: Option<u64>,
    first_sealed: Option<u64>,
    front: Option<u64>,
) -> Result<(), PartitionRecoveryError> {
    // Local on purpose: metadata at boot can trail the last truncation this
    // replica enforced, so comparing with it would refuse healthy replicas.
    if let (Some(trim_point), Some(first_start)) = (trim_point, front)
        && first_start > trim_point.saturating_add(1)
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::FrontAboveTrimPoint {
                first_start,
                trim_point,
            }),
        );
    }
    // Retention retires a record with the trim point, and an eviction makes
    // it remote, before either unlinks the segment.
    if let (Some(sealed_start), Some(first_start)) = (first_sealed, front)
        && sealed_start < first_start
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::FrontAboveSealedRecord {
                first_start,
                sealed_start,
            }),
        );
    }
    Ok(())
}

/// What boot needs of the segments a chain has not retired, read in one
/// pass over the chain's records.
#[derive(Default)]
pub(super) struct LiveRecords {
    /// The segments whose latest record is remote, by start offset.
    pub(super) remote: BTreeMap<u64, SegmentRecord>,
    /// The first segment whose latest record is sealed.
    pub(super) first_sealed: Option<u64>,
}

impl LiveRecords {
    pub(super) fn read(chain: &Chain) -> Self {
        let mut live = Self::default();
        for (start_offset, record) in chain.live_segments() {
            match record {
                ChainRecord::Remote(segment) => {
                    let _: Option<SegmentRecord> = live.remote.insert(start_offset, segment);
                }
                ChainRecord::Sealed(_) => {
                    let _: &mut u64 = live.first_sealed.get_or_insert(start_offset);
                }
                ChainRecord::TrimPoint(_) | ChainRecord::Advanced(_) => {}
            }
        }
        live
    }
}

/// The remote segments whose `.log` is gone, which must be the front of the
/// chain and end below the WAL checkpoint-cursor segment. A remote segment
/// whose `.log` is still here is local: a crash cut its eviction short.
pub(super) fn tiered_prefix(
    identity: PartitionIdentity<'_>,
    remote: &BTreeMap<u64, SegmentRecord>,
    local_starts: &[u64],
    checkpoint: Option<SegmentPosition>,
) -> Result<Vec<SegmentRecord>, PartitionRecoveryError> {
    let tiered: Vec<SegmentRecord> = remote
        .values()
        .filter(|segment| local_starts.binary_search(&segment.start_offset).is_err())
        .copied()
        .collect();
    let Some(last) = tiered.last() else {
        return Ok(tiered);
    };
    let local_start = local_starts.first().copied();
    if local_start.is_none_or(|local_start| local_start < last.start_offset) {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::TieredOutsidePrefix {
                tiered_start: last.start_offset,
                local_start,
            }),
        );
    }
    if let Some(checkpoint) = checkpoint
        && last.end_offset >= checkpoint.start_offset
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::TieredAtCheckpoint {
                tiered_start: last.start_offset,
                checkpoint_start: checkpoint.start_offset,
            }),
        );
    }
    Ok(tiered)
}
