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

use super::{PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment};
use crate::segment_chain::{Chain, ChainRecord};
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

/// Refuse a log that starts at `front` when `chain` does not account for it:
/// more than one offset above the trim point, or above a segment the chain
/// records as sealed.
pub(super) fn check_front(
    identity: PartitionIdentity<'_>,
    chain: Option<&Chain>,
    front: Option<u64>,
) -> Result<(), PartitionRecoveryError> {
    // Local on purpose: metadata at boot can trail the last truncation this
    // replica enforced, so comparing with it would refuse healthy replicas.
    if let (Some(trim_point), Some(first_start)) = (chain.and_then(Chain::trim_point), front)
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
    if let (Some(chain), Some(first_start)) = (chain, front)
        && let Some(sealed_start) = chain
            .live_segments()
            .range(..first_start)
            .find_map(|(start, record)| matches!(record, ChainRecord::Sealed(_)).then_some(*start))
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
