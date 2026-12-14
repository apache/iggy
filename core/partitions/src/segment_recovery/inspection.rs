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

use super::file_scanner::FileScanner;
use super::{
    PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment,
    ScanScratch, SegmentFiles, SegmentLoad, SweptDirectory, batch_verifies,
    ensure_contiguous_chain, file_len, header_at, open_messages_file, plan_local_segment,
    read_partition_chain, remote_segments, sweep_scratch_files_and_collect_offsets, tiered_prefix,
};
use crate::PartitionsConfig;
use crate::segment::SegmentLocation;
use crate::segment_chain::{Chain, SegmentRecord, chain_path};
use journal::partition_journal::SegmentPosition;
use server_common::sharding::IggyNamespace;
use server_common::yield_to_reactor;
use std::fmt;
use std::path::PathBuf;

/// What boot's segment recovery would serve and change for one partition,
/// found without changing a byte.
#[derive(Debug, Default)]
pub struct SegmentInspection {
    /// Segments whose `.log` is on this disk.
    pub local_segments: u64,
    /// The local logs and byte ranges verified before any planned changes.
    pub verified_prefixes: Vec<(PathBuf, u64)>,
    /// The chain records of the segments that left this disk.
    pub remote_segments: Vec<SegmentRecord>,
    /// Batches verified from the first byte of every local segment.
    pub batches: u64,
    /// Messages in the local segments.
    pub messages: u64,
    /// One past the last offset a segment holds, `None` while none holds one.
    pub next_offset: Option<u64>,
    /// What boot would change on disk.
    pub repairs: Vec<SegmentRepair>,
}

/// A change boot's segment recovery makes without losing a verified batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentRepair {
    /// Remove a scratch file or an index without its log.
    Sweep {
        /// The file.
        path: PathBuf,
    },
    /// Cut bytes past the last whole batch off a segment log.
    CutLog {
        /// The segment.
        start_offset: u64,
        /// The length before.
        from: u64,
        /// The length after.
        to: u64,
    },
    /// Cut index entries past the log.
    CutIndex {
        /// The segment.
        start_offset: u64,
        /// The length before.
        from: u64,
        /// The length after.
        to: u64,
    },
    /// Rebuild an index the log does not back.
    RebuildIndex {
        /// The segment.
        start_offset: u64,
    },
    /// Move aside a segment in which no batch decodes, and start it empty.
    FenceUnreadable {
        /// The segment.
        start_offset: u64,
        /// Its unreadable bytes.
        bytes: u64,
    },
    /// Cut a torn record off the segment chain.
    CutChain {
        /// The length before.
        from: u64,
        /// The length after.
        to: u64,
    },
}

/// Why the segments of a partition cannot be served as they are.
#[derive(Debug, thiserror::Error)]
pub enum SegmentInspectionError {
    /// Boot's own recovery refuses the partition, or cannot read it.
    #[error(transparent)]
    Recovery(#[from] PartitionRecoveryError),
    /// A batch boot would serve does not verify.
    #[error(
        "segment {start_offset} in {path} holds bytes at {position} that are not a verified batch, inside the {served_bytes} bytes boot serves"
    )]
    DamagedBatch {
        /// The segment log.
        path: String,
        /// The segment.
        start_offset: u64,
        /// Where the damage starts.
        position: u64,
        /// The bytes boot keeps.
        served_bytes: u64,
    },
    /// A verified batch belongs to another partition.
    #[error(
        "segment {start_offset} in {path} holds a batch of partition {batch_partition_id} at byte {position}"
    )]
    ForeignBatch {
        /// The segment log.
        path: String,
        /// The segment.
        start_offset: u64,
        /// The partition the batch names.
        batch_partition_id: u64,
        /// Where the batch starts.
        position: u64,
    },
    /// A verified batch does not continue the offsets before it.
    #[error(
        "segment {start_offset} in {path} holds offset {found_offset} at byte {position} where offset {expected_offset} follows"
    )]
    OffsetDiscontinuity {
        /// The segment log.
        path: String,
        /// The segment.
        start_offset: u64,
        /// The offset that follows the batch before.
        expected_offset: u64,
        /// The offset the batch holds.
        found_offset: u64,
        /// Where the batch starts.
        position: u64,
    },
    /// The batches end at another offset than boot plans.
    #[error(
        "segment {start_offset} in {path} ends at offset {walked_end} where boot plans {planned_end}"
    )]
    EndMismatch {
        /// The segment log.
        path: String,
        /// The segment.
        start_offset: u64,
        /// The last offset of the batches.
        walked_end: u64,
        /// The last offset boot plans.
        planned_end: u64,
    },
}

#[derive(Default)]
struct WalkedBatches {
    batches: u64,
    messages: u64,
}

/// Run boot's segment recovery for the partition in `partition_path` up to the
/// plan it accepts, then verify every batch of that plan from its first byte.
///
/// Boot reads `partition_path` from `config`. An interrupted install keeps
/// the copy boot restores elsewhere, so the caller names the directory.
///
/// # Errors
/// [`SegmentInspectionError::Recovery`] when boot would refuse the partition or
/// cannot read it, and the other variants for a planned batch that does not verify.
pub async fn inspect_segments(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    partition_path: &str,
    durable_segments: bool,
    checkpoint: Option<SegmentPosition>,
    files: SegmentFiles,
) -> Result<SegmentInspection, SegmentInspectionError> {
    let identity = PartitionIdentity {
        partition_path,
        stream_id: namespace.stream_id(),
        topic_id: namespace.topic_id(),
        partition_id: namespace.partition_id(),
    };
    let chain = read_partition_chain(identity).await?;
    let remote = chain.as_ref().map_or_default(remote_segments);
    let keep_front_stems = files == SegmentFiles::TieredLogs && chain.is_none();
    let SweptDirectory {
        mut start_offsets,
        swept,
        ..
    } = sweep_scratch_files_and_collect_offsets(partition_path, &remote, keep_front_stems, false)
        .await?;
    start_offsets.sort_unstable();
    let tiered = tiered_prefix(identity, &remote, &start_offsets, checkpoint)?;
    if let Some(checkpoint) = checkpoint {
        start_offsets.retain(|offset| {
            *offset < checkpoint.next_offset || *offset == checkpoint.start_offset
        });
    }
    let max_size = config.segment_size;
    let load = SegmentLoad {
        identity,
        checkpoint,
        either_shape: files == SegmentFiles::EitherShape,
        durable_segments,
        max_size,
        stage_index: false,
    };
    let mut scratch = ScanScratch::default();
    let mut planned = Vec::with_capacity(tiered.len() + start_offsets.len());
    for record in &tiered {
        planned.push(PlannedSegment::tiered(config, namespace, record, max_size));
    }
    for start_offset in start_offsets {
        let previous_end = planned.last().map(|previous| previous.segment.end_offset);
        planned.push(plan_local_segment(&load, start_offset, previous_end, &mut scratch).await?);
    }
    if let (Some(trim_point), Some(first)) =
        (chain.as_ref().and_then(Chain::trim_point), planned.first())
        && first.segment.start_offset > trim_point.saturating_add(1)
    {
        return Err(identity
            .refusal(PartitionRecoveryRefusal::FrontAboveTrimPoint {
                first_start: first.segment.start_offset,
                trim_point,
            })
            .into());
    }
    ensure_contiguous_chain(identity, &planned).await?;

    let mut inspection = SegmentInspection {
        remote_segments: tiered,
        repairs: swept
            .into_iter()
            .map(|path| SegmentRepair::Sweep { path })
            .collect(),
        ..SegmentInspection::default()
    };
    if let Some(chain) = chain.as_ref().filter(|chain| chain.torn_tail) {
        let from = file_len(&chain_path(partition_path)).await?;
        inspection.repairs.push(SegmentRepair::CutChain {
            from,
            to: chain.valid_len,
        });
    }
    for plan in &planned {
        inspect_planned_segment(identity, checkpoint, plan, &mut inspection, &mut scratch).await?;
    }
    Ok(inspection)
}

/// Record what boot changes for one planned segment, and verify its batches.
async fn inspect_planned_segment(
    identity: PartitionIdentity<'_>,
    checkpoint: Option<SegmentPosition>,
    plan: &PlannedSegment,
    inspection: &mut SegmentInspection,
    scratch: &mut ScanScratch,
) -> Result<(), SegmentInspectionError> {
    let segment = &plan.segment;
    let start_offset = segment.start_offset;
    let served = segment.size.as_bytes_u64();
    if segment.location == SegmentLocation::Remote {
        inspection.next_offset = Some(segment.end_offset.saturating_add(1));
        return Ok(());
    }
    inspection.local_segments += 1;
    // Boot leaves the checkpoint segment's bytes past the checkpoint to the WAL
    // and rebuilds its index on every start, so neither is a repair.
    let checkpoint_segment =
        checkpoint.is_some_and(|checkpoint| checkpoint.start_offset == start_offset);
    let on_disk = file_len(&plan.messages_path).await?;
    if plan.recovered_empty && on_disk > 0 {
        inspection.repairs.push(SegmentRepair::FenceUnreadable {
            start_offset,
            bytes: on_disk,
        });
    } else if !checkpoint_segment && on_disk > served {
        inspection.repairs.push(SegmentRepair::CutLog {
            start_offset,
            from: on_disk,
            to: served,
        });
    }
    if !checkpoint_segment {
        if plan.rebuilt_index_staging.is_some() {
            inspection
                .repairs
                .push(SegmentRepair::RebuildIndex { start_offset });
        } else {
            let index_on_disk = file_len(&plan.index_path).await?;
            if index_on_disk > plan.index_size {
                inspection.repairs.push(SegmentRepair::CutIndex {
                    start_offset,
                    from: index_on_disk,
                    to: plan.index_size,
                });
            }
        }
    }
    if served == 0 {
        // An empty segment still proves every offset below its start was minted.
        inspection.next_offset = inspection.next_offset.max(Some(start_offset));
        return Ok(());
    }
    inspection
        .verified_prefixes
        .push((PathBuf::from(&plan.messages_path), served));
    if segment.holds_placed {
        // Boot walks a placed segment from its first byte and verifies every batch.
        inspection.messages += segment
            .end_offset
            .saturating_add(1)
            .saturating_sub(start_offset);
    } else {
        let walked = verify_batches(identity, plan, scratch).await?;
        inspection.batches += walked.batches;
        inspection.messages += walked.messages;
    }
    inspection.next_offset = Some(segment.end_offset.saturating_add(1));
    Ok(())
}

/// Verify every batch of `plan` from its first byte to the length boot serves.
async fn verify_batches(
    identity: PartitionIdentity<'_>,
    plan: &PlannedSegment,
    scratch: &mut ScanScratch,
) -> Result<WalkedBatches, SegmentInspectionError> {
    let start_offset = plan.segment.start_offset;
    let served = plan.segment.size.as_bytes_u64();
    let path = plan.messages_path.as_str();
    let messages_file = open_messages_file(identity, path).await?;
    let mut scanner = FileScanner::new(&messages_file, served, scratch);
    let mut walked = WalkedBatches::default();
    let mut position = 0u64;
    let mut expected_offset = None;
    let mut last_offset = None;
    while position < served {
        let damaged = || SegmentInspectionError::DamagedBatch {
            path: path.to_owned(),
            start_offset,
            position,
            served_bytes: served,
        };
        let Some(header) = header_at(identity, &mut scanner, path, position).await? else {
            return Err(damaged());
        };
        let total_size = header.total_size();
        let extent = position.saturating_add(total_size as u64);
        if extent > served
            || !batch_verifies(identity, &mut scanner, path, position, total_size).await?
        {
            return Err(damaged());
        }
        if header.partition_id != identity.partition_id as u64 {
            return Err(SegmentInspectionError::ForeignBatch {
                path: path.to_owned(),
                start_offset,
                batch_partition_id: header.partition_id,
                position,
            });
        }
        if let Some(expected_offset) = expected_offset
            && header.base_offset != expected_offset
        {
            return Err(SegmentInspectionError::OffsetDiscontinuity {
                path: path.to_owned(),
                start_offset,
                expected_offset,
                found_offset: header.base_offset,
                position,
            });
        }
        if header.message_count > 0 {
            let last = header
                .base_offset
                .saturating_add(u64::from(header.message_count) - 1);
            last_offset = Some(last);
            expected_offset = Some(last.saturating_add(1));
            walked.messages += u64::from(header.message_count);
        }
        walked.batches += 1;
        position = extent;
        if scanner.take_refilled() {
            yield_to_reactor().await;
        }
    }
    if let Some(walked_end) = last_offset
        && walked_end != plan.segment.end_offset
    {
        return Err(SegmentInspectionError::EndMismatch {
            path: path.to_owned(),
            start_offset,
            walked_end,
            planned_end: plan.segment.end_offset,
        });
    }
    Ok(walked)
}

impl fmt::Display for SegmentRepair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sweep { path } => write!(f, "remove the scratch file {}", path.display()),
            Self::CutLog {
                start_offset,
                from,
                to,
            } => write!(
                f,
                "cut the torn tail of segment {start_offset} from {from} to {to} bytes"
            ),
            Self::CutIndex {
                start_offset,
                from,
                to,
            } => write!(
                f,
                "cut the index of segment {start_offset} from {from} to {to} bytes"
            ),
            Self::RebuildIndex { start_offset } => {
                write!(
                    f,
                    "rebuild the index of segment {start_offset} from its log"
                )
            }
            Self::FenceUnreadable {
                start_offset,
                bytes,
            } => write!(
                f,
                "move aside segment {start_offset}, whose {bytes} bytes hold no whole batch"
            ),
            Self::CutChain { from, to } => {
                write!(f, "cut the torn segment chain from {from} to {to} bytes")
            }
        }
    }
}
