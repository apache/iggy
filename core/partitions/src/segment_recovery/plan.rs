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

use super::directory::{SweptDirectory, sweep_scratch_files_and_collect_offsets};
use super::front::check_planted_front;
use super::trimmed::{verify_trimmed_front, verify_trimmed_prefix, verify_trimmed_records};
use super::{
    PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment,
    ScanScratch, SegmentFiles, WalRecoveryEvidence, ensure_contiguous_chain, file_len,
    plan_local_segment, tiered_prefix,
};
use crate::segment_chain::{Chain, ChainRecord, SegmentRecord};
use crate::{PartitionPersistence, PartitionsConfig};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyByteSize, IggyError};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::SegmentPosition;
use journal::read_only_storage::ReadOnlyStorage;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(super) struct SegmentPlan {
    pub(super) planned: Vec<PlannedSegment>,
    pub(super) first_start: Option<u64>,
    pub(super) stems_without_log: Vec<u64>,
    pub(super) swept: Vec<PathBuf>,
    pub(super) trimmed: Vec<u64>,
    pub(super) tiered: Vec<SegmentRecord>,
    pub(super) scratch: ScanScratch,
}

#[expect(
    clippy::too_many_lines,
    reason = "segment planning keeps the ordered Pass A validation checks in one sequence"
)]
pub(super) async fn plan_segments<S: DurableStorage>(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    files: SegmentFiles,
    load: &SegmentLoad<'_>,
    evidence: &WalRecoveryEvidence,
    wal: Option<&PartitionPersistence<S>>,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
) -> Result<SegmentPlan, PartitionRecoveryError> {
    let identity = load.identity;
    let checkpoint_seal =
        super::checkpoint_seal_for_repair(load, evidence, wal, replicated_prepares.is_some());
    let trim_point = evidence.chain.as_ref().and_then(Chain::trim_point);
    let tiered_logs = files == SegmentFiles::TieredLogs;
    let live = &evidence.live;
    if let (true, Some(trim_point)) = (tiered_logs, trim_point) {
        verify_trimmed_records(load, trim_point, live)?;
    }
    let SweptDirectory {
        mut start_offsets,
        stems_without_log,
        swept,
    } = collect_segment_files(
        files,
        load,
        evidence,
        wal.is_some() && replicated_prepares.is_none(),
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
    let (local_starts, replay_starts) = local_starts.split_at(local_prefix);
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
    }
    verify_live_seals(load, trim_point, live, &planned)?;
    let recorded_tiering = evidence
        .chain
        .as_ref()
        .is_some_and(|chain| !chain.records.is_empty());
    let replay_front = if tiered_logs || recorded_tiering {
        verify_tiered_checkpoint(
            load,
            evidence,
            trim_point,
            local_starts,
            replay_starts.first().copied(),
            wal.filter(|_| !recorded_tiering),
            replicated_prepares,
        )
        .await?
    } else {
        None
    };
    check_planted_front(identity, trim_point, &planned, load.checkpoint)?;
    check_retained_front(files, identity, evidence, &planned, load.checkpoint).await?;
    ensure_contiguous_chain(identity, &planned).await?;

    start_offsets.truncate(first_live);
    Ok(SegmentPlan {
        first_start: planned
            .first()
            .map(|plan| plan.segment.start_offset)
            .or(replay_front),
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

async fn check_retained_front(
    files: SegmentFiles,
    identity: PartitionIdentity<'_>,
    evidence: &WalRecoveryEvidence,
    planned: &[PlannedSegment],
    checkpoint: Option<SegmentPosition>,
) -> Result<(), PartitionRecoveryError> {
    if files != SegmentFiles::Logs || evidence.chain.is_some() {
        return Ok(());
    }
    let Some(front) = evidence.retained_front(identity).await? else {
        return Ok(());
    };
    let expiry = evidence.local_expiry(identity).await?;
    let authorized = expiry
        .filter(|proof| proof.start <= front.first_offset)
        .map_or(front.first_offset, |proof| {
            front.first_offset.max(proof.through.saturating_add(1))
        });
    if let Some(first) = planned.first()
        && first.segment.start_offset > authorized
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::MissingSealedSegment {
                start_offset: authorized,
            }),
        );
    }
    if planned.is_empty()
        && let Some(checkpoint) = checkpoint
        && checkpoint.length > 0
        && checkpoint.next_offset > authorized
    {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::MissingSealedSegment {
                start_offset: checkpoint.start_offset,
            }),
        );
    }
    Ok(())
}

async fn collect_segment_files(
    files: SegmentFiles,
    load: &SegmentLoad<'_>,
    evidence: &WalRecoveryEvidence,
    local_wal: bool,
) -> Result<SweptDirectory, PartitionRecoveryError> {
    let keep_front_stems = files == SegmentFiles::TieredLogs && evidence.chain.is_none();
    let expiry = if files == SegmentFiles::Logs && local_wal && evidence.chain.is_none() {
        evidence.local_expiry(load.identity).await?
    } else {
        None
    };
    // The sweep and the segment plan use the same directory listing. An unreadable
    // partition directory must stop recovery before either uses an incomplete set.
    sweep_scratch_files_and_collect_offsets(
        load.identity.storage,
        load.identity.partition_path,
        &evidence.live,
        keep_front_stems,
        expiry,
        load.overlay,
    )
    .await
}

/// Seals can reach disk before the WAL checkpoints the batches that produced them.
/// Only the prefix being recovered must already be present in the segment plan.
fn verify_live_seals(
    load: &SegmentLoad<'_>,
    trim_point: Option<u64>,
    live: &BTreeMap<u64, ChainRecord>,
    planned: &[PlannedSegment],
) -> Result<(), PartitionRecoveryError> {
    let mut plans = planned.iter().peekable();
    for record in live
        .values()
        .filter_map(ChainRecord::segment)
        .take_while(|record| load.includes_segment(record.start_offset))
    {
        let start_offset = record.start_offset;
        while plans
            .next_if(|plan| plan.segment.start_offset < start_offset)
            .is_some()
        {}
        let Some(plan) = plans.next_if(|plan| plan.segment.start_offset == start_offset) else {
            return Err(load.identity.refusal(trim_point.map_or(
                PartitionRecoveryRefusal::MissingSealedSegment { start_offset },
                |trim_point| PartitionRecoveryRefusal::MissingUntrimmedSegment {
                    start_offset,
                    trim_point,
                },
            )));
        };
        // A later seal can cover bytes beyond the checkpoint in the cursor's segment.
        if load
            .checkpoint
            .is_none_or(|checkpoint| checkpoint.start_offset != start_offset)
        {
            verify_sealed_end(load, plan, record.end_offset)?;
        }
    }
    Ok(())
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

/// A missing, nonempty cursor can hide checkpointed messages even without a seal.
/// Return the verified front boot will plant when local retention retired the cursor.
async fn verify_tiered_checkpoint<S: DurableStorage>(
    load: &SegmentLoad<'_>,
    evidence: &WalRecoveryEvidence,
    trim_point: Option<u64>,
    local_starts: &[u64],
    first_replay_start: Option<u64>,
    wal: Option<&PartitionPersistence<S>>,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
) -> Result<Option<u64>, PartitionRecoveryError> {
    let Some(cursor) = load.checkpoint else {
        return Ok(None);
    };
    if cursor.length == 0 || local_starts.binary_search(&cursor.start_offset).is_ok() {
        return Ok(None);
    }
    if let Some(trim_point) = trim_point {
        if cursor.next_offset <= trim_point.saturating_add(1) {
            return Ok(None);
        }
        return Err(load
            .identity
            .refusal(PartitionRecoveryRefusal::MissingUntrimmedSegment {
                start_offset: cursor.start_offset,
                trim_point,
            }));
    }
    // Local retention could only remove a prefix. A surviving predecessor or
    // a chain that already recorded tiering rules out the pre-enable history.
    if local_starts.is_empty()
        && let Some(wal) =
            wal.filter(|wal| wal.segment_checkpoint_is_full() || replicated_prepares.is_none())
        && wal
            .recovered_segment_tail()
            .is_some_and(|tail| tail.next_offset >= evidence.committed_frontier)
    {
        let full = wal.segment_checkpoint_is_full();
        let expiry = evidence.local_expiry(load.identity).await?;
        let expired = cursor.next_offset.checked_sub(1).is_some_and(|end| {
            expiry
                .is_some_and(|proof| proof.covers(cursor.start_offset, end) && proof.through == end)
        });
        if full && expired {
            return Ok(Some(cursor.next_offset));
        }
        // A singleton can roll before filling the log. Require both the
        // exact expiry and a committed successor before replaying that roll.
        if (full || expired)
            && expiry.is_none_or(|proof| proof.through < cursor.next_offset)
            && first_replay_start == Some(cursor.next_offset)
        {
            let commit = replicated_prepares
                .map_or_else(|| wal.head(), |prepares| wal.prepare_commit(prepares));
            if wal
                .committed_segment_successor(commit)
                .is_some_and(|next| next.start_offset == cursor.next_offset)
            {
                return Ok(Some(cursor.next_offset));
            }
        }
    }
    Err(load
        .identity
        .refusal(PartitionRecoveryRefusal::CheckpointSizeMismatch {
            start_offset: cursor.start_offset,
            validated_bytes: 0,
            expected_bytes: cursor.length,
        }))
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
        let size = file_len(self.identity.storage, &path).await?;
        Ok((path, size))
    }
}
