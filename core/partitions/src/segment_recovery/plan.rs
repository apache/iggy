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

//! Recovery layout shared by writable boot and stopped-disk inspection.

use super::trimmed::{
    verify_live_plan, verify_trimmed_front, verify_trimmed_prefix, verify_trimmed_records,
};
use super::{
    PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment,
    ScanScratch, SegmentFiles, SweptDirectory, WalRecoveryEvidence, ensure_contiguous_chain,
    file_len, plan_local_segment, sweep_scratch_files_and_collect_offsets, tiered_prefix,
};
use crate::PartitionsConfig;
use crate::segment_chain::{Chain, SegmentRecord};
use iggy_common::{IggyByteSize, IggyError};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::SegmentPosition;
use journal::read_only_storage::ReadOnlyStorage;
use server_common::sharding::IggyNamespace;
use std::path::{Path, PathBuf};

pub(super) struct SegmentPlan {
    pub(super) planned: Vec<PlannedSegment>,
    pub(super) stems_without_log: Vec<u64>,
    pub(super) swept: Vec<PathBuf>,
    pub(super) trimmed: Vec<u64>,
    pub(super) tiered: Vec<SegmentRecord>,
    pub(super) scratch: ScanScratch,
}

pub(super) async fn plan_segments(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    files: SegmentFiles,
    load: &SegmentLoad<'_>,
    evidence: &WalRecoveryEvidence,
    checkpoint_seal: Option<&SegmentRecord>,
) -> Result<SegmentPlan, PartitionRecoveryError> {
    let identity = load.identity;
    let trim_point = evidence.chain.as_ref().and_then(Chain::trim_point);
    let tiered_logs = files == SegmentFiles::TieredLogs;
    let live = &evidence.live;
    if let (true, Some(trim_point)) = (tiered_logs, trim_point) {
        verify_trimmed_records(load, trim_point, live)?;
    }
    let keep_front_stems = tiered_logs && evidence.chain.is_none();
    // ONE directory walk feeds both: the sweep only ever unlinks `.staging` and
    // orphan `.index` files, never a `.log`, so the log stems it already
    // collects ARE the post-sweep start-offset set. Note the error policy is
    // the collect side's (NotFound => empty, anything else => refuse boot); the
    // sweep's silent return would swallow an EACCES that must not be ignored.
    let SweptDirectory {
        mut start_offsets,
        stems_without_log,
        swept,
    } = sweep_scratch_files_and_collect_offsets(
        identity.partition_path,
        live,
        keep_front_stems,
        load.overlay,
    )
    .await?;
    start_offsets.sort_unstable();
    let mut scratch = ScanScratch::default();
    let first_live = match (tiered_logs, trim_point) {
        (true, Some(trim_point)) => {
            verify_trimmed_prefix(load, trim_point, &start_offsets, &mut scratch).await?
        }
        _ => 0,
    };
    let local_starts = &start_offsets[first_live..];
    let tiered = tiered_prefix(identity, live, local_starts, load.checkpoint)?;
    let local_prefix = local_starts.partition_point(|&start| load.includes_segment(start));
    let local_starts = &local_starts[..local_prefix];
    // Pass A: derive every segment's bounds without touching an existing
    // byte (the only write is each rebuilt index staged to a fresh
    // `.staging` scratch file). Nothing moves until the WHOLE chain is
    // accepted, so a refusal raised by a later segment (or by the chain
    // guard) leaves the earlier segments' files byte-identical for the
    // caller's quarantine to keep.
    let mut planned = Vec::with_capacity(tiered.len() + local_starts.len());
    for record in &tiered {
        planned.push(PlannedSegment::tiered(
            config,
            namespace,
            record,
            load.max_size,
        ));
    }
    for &start_offset in local_starts {
        let previous_end = planned.last().map(|previous| previous.segment.end_offset);
        let checkpoint_seal = checkpoint_seal.filter(|seal| {
            seal.start_offset == start_offset && local_starts.last() == Some(&start_offset)
        });
        planned.push(
            plan_local_segment(
                load,
                start_offset,
                previous_end,
                checkpoint_seal,
                &mut scratch,
            )
            .await?,
        );
    }

    if let Some(trim_point) = trim_point {
        verify_trimmed_front(identity, trim_point, &planned)?;
        if tiered_logs {
            verify_live_plan(load, trim_point, live, &planned)?;
        }
    }

    // Pass B: the chain guard reads the planned bounds and, for a gap, the
    // anchor beside it, so it can refuse BEFORE anything is truncated.
    ensure_contiguous_chain(identity, &planned).await?;

    start_offsets.truncate(first_live);
    Ok(SegmentPlan {
        planned,
        stems_without_log,
        swept,
        trimmed: start_offsets,
        tiered: if load.overlay.is_some() {
            tiered.into_iter().copied().collect()
        } else {
            Vec::new()
        },
        scratch,
    })
}

pub(super) fn verify_checkpoint_prefix(
    identity: PartitionIdentity<'_>,
    checkpoint: SegmentPosition,
    bounds: Option<(u64, u64)>,
) -> Result<(), PartitionRecoveryError> {
    let validated_bytes = bounds.map_or(0, |(size, _)| size);
    if validated_bytes != checkpoint.length {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::CheckpointSizeMismatch {
                start_offset: checkpoint.start_offset,
                validated_bytes,
                expected_bytes: checkpoint.length,
            }),
        );
    }
    if let Some((_, end_offset)) = bounds
        && validated_bytes > 0
        && end_offset.checked_add(1) != Some(checkpoint.next_offset)
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::CheckpointOffsetMismatch {
                start_offset: checkpoint.start_offset,
                end_offset,
                next_offset: checkpoint.next_offset,
            }),
        );
    }
    Ok(())
}

/// What pass A reads every local segment of one partition load with.
#[derive(Clone, Copy)]
pub(super) struct SegmentLoad<'load> {
    pub(super) identity: PartitionIdentity<'load>,
    pub(super) checkpoint: Option<SegmentPosition>,
    pub(super) either_shape: bool,
    pub(super) durable_segments: bool,
    pub(super) max_size: IggyByteSize,
    /// The logical directory after replay. `None` means writable recovery.
    pub(super) overlay: Option<(&'load ReadOnlyStorage, &'load Path)>,
}

impl SegmentLoad<'_> {
    pub(super) fn includes_segment(&self, start_offset: u64) -> bool {
        self.checkpoint.is_none_or(|checkpoint| {
            start_offset < checkpoint.next_offset || start_offset == checkpoint.start_offset
        })
    }

    pub(super) async fn log_source(
        &self,
        start_offset: u64,
    ) -> Result<(String, u64), PartitionRecoveryError> {
        let name = format!("{start_offset:020}.log");
        if let Some((storage, directory)) = self.overlay {
            let logical = directory.join(&name);
            let file = storage
                .open(&logical, OpenMode::Read)
                .await
                .map_err(|error| {
                    tracing::error!(path = %logical.display(), %error, "cannot open a projected log");
                    IggyError::CannotReadFile
                })?;
            let size = file.length().await.map_err(|error| {
                tracing::error!(path = %logical.display(), %error, "cannot determine the projected log length");
                IggyError::CannotReadFile
            })?;
            if size == 0 {
                // An empty WAL tail may exist only in the overlay.
                return Ok((logical.to_string_lossy().into_owned(), size));
            }
            let backing = storage
                .backing_path(&logical)
                .map_err(|error| {
                    tracing::error!(path = %logical.display(), %error, "cannot resolve a projected log");
                    IggyError::CannotReadFile
                })?;
            return Ok((backing.to_string_lossy().into_owned(), size));
        }
        let path = format!("{}/{name}", self.identity.partition_path);
        let size = file_len(&path).await?;
        Ok((path, size))
    }
}
