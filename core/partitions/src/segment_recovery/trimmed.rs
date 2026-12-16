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

use super::{
    Chain, ChainRecord, FileScanner, PartitionRecoveryError, PartitionRecoveryRefusal,
    PlannedSegment, ScanScratch, SegmentLoad, file_len, fsync_dir, open_messages_file,
    walk_chain_from_anchor,
};
use crate::IggyIndex;
use compio::fs;
use std::io;
use tracing::warn;

// Use the local trim: metadata can trail the last truncation this replica enforced.
pub(super) fn verify_trimmed_front(
    load: &SegmentLoad<'_>,
    chain: &Chain,
    trim_point: u64,
    first: Option<&PlannedSegment>,
    found_residue: bool,
) -> Result<(), PartitionRecoveryError> {
    if let Some(first) = first {
        if first.segment.start_offset > trim_point.saturating_add(1) {
            return Err(load
                .identity
                .refusal(PartitionRecoveryRefusal::FrontAboveTrimPoint {
                    first_start: first.segment.start_offset,
                    trim_point,
                }));
        }
    } else if found_residue
        && let Some(start_offset) = chain
            .records
            .iter()
            .filter_map(ChainRecord::segment)
            .filter(|segment| load.includes_segment(segment.start_offset))
            .filter(|segment| segment.end_offset > trim_point)
            .map(|segment| segment.start_offset)
            .min()
    {
        return Err(load
            .identity
            .refusal(PartitionRecoveryRefusal::MissingUntrimmedSegment {
                start_offset,
                trim_point,
            }));
    }
    Ok(())
}

/// A crash after the trim record reached disk can leave old local files.
/// Prove the files are retired before planning the live prefix.
pub(super) async fn verify_trimmed_prefix(
    load: &SegmentLoad<'_>,
    chain: &Chain,
    trim_point: u64,
    start_offsets: &[u64],
    scratch: &mut ScanScratch,
) -> Result<usize, PartitionRecoveryError> {
    let first_live = start_offsets.partition_point(|start| *start <= trim_point);
    let trimmed = &start_offsets[..first_live];
    if trimmed.is_empty() {
        return Ok(first_live);
    }
    if let Some(record) = chain
        .records
        .iter()
        .filter_map(ChainRecord::segment)
        .filter(|record| load.includes_segment(record.start_offset))
        .find(|record| {
            record.end_offset > trim_point && trimmed.binary_search(&record.start_offset).is_ok()
        })
    {
        return Err(load.identity.refusal(
            PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
                start_offset: record.start_offset,
                trim_point,
            },
        ));
    }
    for &start_offset in trimmed {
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
    let messages_path = load.config.get_messages_path(
        identity.stream_id,
        identity.topic_id,
        identity.partition_id,
        start_offset,
    );
    let size = file_len(&messages_path).await?;
    let refusal = || {
        identity.refusal(
            PartitionRecoveryRefusal::LocalSegmentNotCoveredByTrimPoint {
                start_offset,
                trim_point,
            },
        )
    };
    if load.checkpoint.is_some_and(|checkpoint| {
        checkpoint.start_offset == start_offset
            && (checkpoint.next_offset > trim_point.saturating_add(1) || checkpoint.length > size)
    }) {
        return Err(refusal());
    }
    if size == 0 {
        return Ok(());
    }
    let messages = open_messages_file(identity, &messages_path).await?;
    let mut scanner = FileScanner::new(&messages, size, scratch);
    let walk = walk_chain_from_anchor(
        identity,
        &mut scanner,
        &messages_path,
        start_offset,
        size,
        IggyIndex::new(start_offset, 0, 0),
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
        let messages = load.config.get_messages_path(
            identity.stream_id,
            identity.topic_id,
            identity.partition_id,
            start_offset,
        );
        let index = load.config.get_index_path(
            identity.stream_id,
            identity.topic_id,
            identity.partition_id,
            start_offset,
        );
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
