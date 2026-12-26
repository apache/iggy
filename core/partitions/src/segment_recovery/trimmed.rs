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

//! Verify and reclaim local files left behind by a durable segment trim.

use super::plan::verify_checkpoint_prefix;
use super::{
    ChainRecord, FileScanner, PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal,
    PlannedSegment, ScanScratch, SegmentLoad, fsync_dir, open_messages_file,
    walk_chain_from_anchor,
};
use crate::{IggyIndex, segment::SegmentLocation};
use compio::fs;
use iggy_common::IggyByteSize;
use std::collections::BTreeMap;
use std::io;
use tracing::warn;

pub(super) fn verify_trimmed_records(
    load: &SegmentLoad<'_>,
    trim_point: u64,
    live: &BTreeMap<u64, ChainRecord>,
) -> Result<(), PartitionRecoveryError> {
    if let Some(record) = live
        .range(..=trim_point)
        .filter_map(|(_, record)| record.segment())
        .find(|record| load.includes_segment(record.start_offset))
    {
        return Err(load.identity.refusal(
            PartitionRecoveryRefusal::ChainSegmentCrossesTrimPoint {
                start_offset: record.start_offset,
                end_offset: record.end_offset,
                trim_point,
            },
        ));
    }
    Ok(())
}

// Use the local trim: metadata can trail the last truncation this replica enforced.
pub(super) fn verify_trimmed_front(
    identity: PartitionIdentity<'_>,
    trim_point: u64,
    planned: &[PlannedSegment],
) -> Result<(), PartitionRecoveryError> {
    if let Some(first) = planned.first()
        && first.segment.start_offset > trim_point.saturating_add(1)
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::FrontAboveTrimPoint {
                first_start: first.segment.start_offset,
                trim_point,
            }),
        );
    }
    Ok(())
}

pub(super) fn verify_live_plan(
    load: &SegmentLoad<'_>,
    trim_point: u64,
    live: &BTreeMap<u64, ChainRecord>,
    planned: &[PlannedSegment],
) -> Result<(), PartitionRecoveryError> {
    let mut plans = planned.iter().peekable();
    for record in live
        .values()
        .filter_map(ChainRecord::segment)
        .filter(|record| load.includes_segment(record.start_offset))
    {
        let start_offset = record.start_offset;
        while plans
            .next_if(|plan| plan.segment.start_offset < start_offset)
            .is_some()
        {}
        let Some(plan) = plans.next_if(|plan| plan.segment.start_offset == start_offset) else {
            return Err(missing_untrimmed(load, start_offset, trim_point));
        };
        // A later seal can cover bytes beyond the checkpoint in the cursor's segment.
        if load
            .checkpoint
            .is_none_or(|checkpoint| checkpoint.start_offset != start_offset)
        {
            verify_sealed_end(load, plan, record.end_offset)?;
        }
    }
    // Check the cursor separately: it can name checkpointed messages in an unsealed segment.
    if let Some(checkpoint) = load.checkpoint
        && checkpoint.length > 0
        && checkpoint.next_offset > trim_point.saturating_add(1)
        && !planned
            .binary_search_by_key(&checkpoint.start_offset, |plan| plan.segment.start_offset)
            .is_ok_and(|index| planned[index].segment.location == SegmentLocation::Local)
    {
        return Err(missing_untrimmed(load, checkpoint.start_offset, trim_point));
    }
    Ok(())
}

fn missing_untrimmed(
    load: &SegmentLoad<'_>,
    start_offset: u64,
    trim_point: u64,
) -> PartitionRecoveryError {
    load.identity
        .refusal(PartitionRecoveryRefusal::MissingUntrimmedSegment {
            start_offset,
            trim_point,
        })
}

fn verify_sealed_end(
    load: &SegmentLoad<'_>,
    plan: &PlannedSegment,
    expected_end: u64,
) -> Result<(), PartitionRecoveryError> {
    let end_offset = plan.segment.end_offset;
    if plan.segment.size == IggyByteSize::default() || end_offset < expected_end {
        return Err(load
            .identity
            .refusal(PartitionRecoveryRefusal::UntrimmedSegmentTooShort {
                start_offset: plan.segment.start_offset,
                expected_end,
            }));
    }
    if end_offset > expected_end {
        return Err(load
            .identity
            .refusal(PartitionRecoveryRefusal::UntrimmedSegmentTooLong {
                start_offset: plan.segment.start_offset,
                end_offset,
                expected_end,
            }));
    }
    Ok(())
}

/// A crash after the trim record reached disk can leave old local files.
/// Prove the files are retired before planning the live prefix.
pub(super) async fn verify_trimmed_prefix(
    load: &SegmentLoad<'_>,
    trim_point: u64,
    start_offsets: &[u64],
    scratch: &mut ScanScratch,
) -> Result<usize, PartitionRecoveryError> {
    let first_live = start_offsets.partition_point(|start| *start <= trim_point);
    for &start_offset in &start_offsets[..first_live] {
        verify_trimmed_local_segment(load, start_offset, trim_point, scratch).await?;
    }
    Ok(first_live)
}

/// Check the entire file without staging an index or trusting a sparse index
/// that might skip live batches in a file with conflicting bounds.
async fn verify_trimmed_local_segment(
    load: &SegmentLoad<'_>,
    start_offset: u64,
    trim_point: u64,
    scratch: &mut ScanScratch,
) -> Result<(), PartitionRecoveryError> {
    let identity = load.identity;
    let (messages_path, size) = load.log_source(start_offset).await?;
    let refusal = || {
        identity.refusal(
            PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
                start_offset,
                trim_point,
            },
        )
    };
    let checkpoint = load
        .checkpoint
        .filter(|cursor| cursor.start_offset == start_offset);
    if checkpoint.is_some_and(|cursor| {
        cursor.next_offset > trim_point.saturating_add(1) || cursor.length > size
    }) {
        return Err(refusal());
    }
    if size == 0 {
        return Ok(());
    }
    if let Some((storage, directory)) = load.overlay {
        let logical = directory.join(format!("{start_offset:020}.log"));
        let preserves_prefix = storage
            .preserves_prefix(&logical, std::path::Path::new(&messages_path), size)
            .await
            .map_err(|error| {
                tracing::error!(path = %logical.display(), backing = %messages_path, %error, "cannot compare a projected log to its backing file");
                super::IggyError::CannotReadFile
            })?;
        if !preserves_prefix {
            return Err(refusal());
        }
    }
    let messages = open_messages_file(identity, &messages_path).await?;
    let mut scanner = FileScanner::new(&messages, size, scratch);
    let first = IggyIndex::new(start_offset, 0, 0);
    let anchor = if let Some(cursor) = checkpoint.filter(|cursor| cursor.length > 0) {
        let prefix = walk_chain_from_anchor(
            identity,
            &mut scanner,
            &messages_path,
            start_offset,
            cursor.length,
            first,
        )
        .await?;
        verify_checkpoint_prefix(
            identity,
            cursor,
            prefix
                .start_timestamp
                .map(|_| (prefix.position, prefix.end_offset)),
        )?;
        if cursor.length == size {
            return Ok(());
        }
        IggyIndex::new(cursor.next_offset, prefix.end_timestamp, cursor.length)
    } else {
        first
    };
    let walk = walk_chain_from_anchor(
        identity,
        &mut scanner,
        &messages_path,
        start_offset,
        size,
        anchor,
    )
    .await?;
    if walk.position == size && walk.end_offset <= trim_point {
        Ok(())
    } else {
        Err(refusal())
    }
}

/// Reclaim files that the accepted live chain no longer needs. A failed
/// unlink leaves residue for the next boot without hiding the live tail.
pub(super) async fn sweep_trimmed_local_segments(load: &SegmentLoad<'_>, trimmed: &[u64]) {
    let identity = load.identity;
    let mut unlinked = false;
    for &start_offset in trimmed {
        let messages = format!("{}/{start_offset:020}.log", identity.partition_path);
        let index = format!("{}/{start_offset:020}.index", identity.partition_path);
        let anchor = crate::segment_anchor::anchor_path(identity.partition_path, start_offset);
        for path in [messages, index, anchor] {
            match fs::remove_file(&path).await {
                Ok(()) => unlinked = true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => {
                    warn!(%path, %error, "cannot unlink a trimmed segment file during recovery");
                    break;
                }
            }
        }
    }
    if unlinked {
        let _: Option<()> = fsync_dir(identity.partition_path).await.ok();
    }
}
