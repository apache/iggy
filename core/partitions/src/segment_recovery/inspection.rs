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
use super::front::planned_front;
use super::wal::{WalRecoveryEvidence, plan_active_tail};
use super::{
    INDEX_EXTENSION, LOG_EXTENSION, PartitionIdentity, PartitionRecoveryError,
    PartitionRecoveryRefusal, PlannedSegment, STAGING_SUFFIX, ScanScratch, SegmentFiles,
    SegmentLoad, SegmentPlan, WalkedBatches, batch_verifies, file_len, header_at,
    open_messages_file, plan_segments,
};
use crate::segment::SegmentLocation;
use crate::segment_anchor::ANCHOR_EXTENSION;
use crate::segment_chain::{SegmentChain, SegmentRecord, chain_path};
use crate::{PartitionPersistence, PartitionsConfig, WalStorage};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyError, TopicRuntimeOptions};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::SegmentPosition;
use journal::read_only_storage::ReadOnlyStorage;
use server_common::iobuf::Owned;
use server_common::sharding::IggyNamespace;
use server_common::{Message, yield_to_reactor};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

/// What boot's segment recovery would serve and change for one partition,
/// found without changing a byte.
#[derive(Debug, Default)]
pub struct SegmentInspection {
    /// Local segments in the recovered layout.
    pub local_segments: u64,
    /// The local logs and byte ranges verified before any planned changes.
    pub verified_prefixes: Vec<(PathBuf, u64, u64)>,
    /// Local front and surviving anchors when a tiered chain needs reconstruction.
    pub missing_chain: bool,
    /// The chain file of a tiered partition is there and records no trim
    /// point. Boot refuses such a copy with peers that holds no segment
    /// above an untrimmed front, see [`crate::untrimmed_front`].
    pub untrimmed_chain: bool,
    /// First offset of the recovered log.
    pub first_start: Option<u64>,
    /// Where the log starts once boot serves it, see
    /// [`crate::RecoveredLog::front`].
    pub front: Option<u64>,
    /// Lower bound recorded by the first batch after a gap.
    pub first_gap_start: Option<u64>,
    /// Index or anchor offsets with no local log.
    pub stems_without_log: Vec<u64>,
    /// Start and end offsets of sealed local segments below the active tail.
    pub local_sealed: Vec<(u64, u64)>,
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
    /// Reclaim a local log and its sidecars below a durable trim point.
    TrimResidue {
        /// The segment's starting offset.
        start_offset: u64,
    },
    /// Replace the sole empty segment at a reserved append position.
    ReanchorEmpty {
        /// The empty segment boot unlinks.
        from: u64,
        /// The reserved append position.
        to: u64,
    },
    /// Move a legacy WAL cursor off a sealed segment.
    MoveWalTail {
        /// The sealed segment.
        from: u64,
        /// The next append segment, including any gap reserved by replay.
        to: u64,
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
    /// A name boot must unlink or create when moving an empty front is unusable.
    #[error("cannot re-anchor the empty segment at {}: {source}", path.display())]
    ReanchorPath {
        /// The segment file or sidecar.
        path: PathBuf,
        /// Why the name cannot be used.
        source: io::Error,
    },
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
    storage: &ReadOnlyStorage,
) -> Result<SegmentInspection, SegmentInspectionError> {
    let directory = config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let backing = WalStorage::new(config.disk_io);
    let load = SegmentLoad {
        identity: inspection_identity(&backing, namespace, partition_path),
        checkpoint,
        either_shape: files == SegmentFiles::EitherShape,
        durable_segments,
        max_size: config.segment_size,
        overlay: Some((storage, Path::new(&directory))),
    };
    let evidence = WalRecoveryEvidence::read_for(load.identity, None, 0).await?;
    let plan =
        plan_segments::<ReadOnlyStorage>(config, namespace, files, &load, &evidence, None, None)
            .await?;
    inspect_plan(&load, files, &evidence, plan).await
}

/// Inspect the segment plan against the same prepare WAL and chain evidence
/// boot uses. Any WAL repair is applied only to the supplied overlay.
///
/// `empty_reanchor` supplies the projected mint position and applied tiered
/// floor when boot may move an empty front after WAL replay.
///
/// # Errors
/// As [`inspect_segments`], or when boot cannot move a sealed WAL cursor or
/// re-anchor its sole empty front.
#[expect(
    clippy::too_many_arguments,
    reason = "explicit recovery and overlay inputs"
)]
pub async fn inspect_wal_segments(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    partition_path: &str,
    runtime: TopicRuntimeOptions,
    storage: &ReadOnlyStorage,
    wal: &mut PartitionPersistence<ReadOnlyStorage>,
    evidence: WalRecoveryEvidence,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
    empty_reanchor: Option<(u64, Option<u64>)>,
) -> Result<SegmentInspection, SegmentInspectionError> {
    let files = SegmentFiles::for_topic(runtime);
    let directory = config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let checkpoint = wal.segment_checkpoint();
    let backing = WalStorage::new(config.disk_io);
    let load = SegmentLoad {
        identity: inspection_identity(&backing, namespace, partition_path),
        checkpoint,
        either_shape: files == SegmentFiles::EitherShape,
        durable_segments: runtime.durability.is_persisted(),
        max_size: runtime.effective_segment_size(),
        overlay: Some((storage, Path::new(&directory))),
    };
    let mut plan = plan_segments(
        config,
        namespace,
        files,
        &load,
        &evidence,
        Some(wal),
        replicated_prepares,
    )
    .await?;
    let roll = plan_active_tail(
        &load,
        &evidence.live,
        &mut plan.planned,
        Some(wal),
        evidence.committed_frontier,
        replicated_prepares,
        plan.scratch.sealed_checkpoint_hashes,
    )?;
    let reanchor = if let (None, Some((mint_frontier, tiered_floor))) = (&roll, empty_reanchor) {
        inspect_empty_reanchor(
            &load,
            &plan.planned,
            &evidence,
            storage,
            Path::new(&directory),
            (mint_frontier, tiered_floor),
            wal,
        )?
    } else {
        None
    };
    let checkpoint_index = roll.as_ref().and_then(|_| {
        plan.planned
            .last_mut()
            .and_then(|tail| tail.checkpoint_index.take())
    });
    let mut inspection = inspect_plan(&load, files, &evidence, plan).await?;
    inspection.repairs.extend(reanchor);
    if let (Some(roll), Some(prior)) = (roll, checkpoint) {
        let directory = Path::new(&directory);
        if let Some(index) = checkpoint_index {
            let name = format!("{:020}.index", prior.start_offset);
            replace_projected_file(storage, directory, &name, &index)
                .await
                .map_err(|error| {
                    tracing::error!(path = %directory.join(&name).display(), %error, "cannot replace a projected checkpoint index");
                    PartitionRecoveryError::from(IggyError::CannotWriteToFile)
                })?;
        }
        let next = roll.publish(&load, wal).await?;
        let index = directory.join(format!("{:020}.index", next.start_offset));
        let _: journal::read_only_storage::ReadOnlyFile = storage
            .open(&index, OpenMode::Create)
            .await
            .map_err(|error| {
                tracing::error!(path = %index.display(), %error, "cannot create a projected successor index");
                PartitionRecoveryError::from(IggyError::CannotWriteToFile)
            })?;
        inspection.local_segments += 1;
        inspection.repairs.push(SegmentRepair::MoveWalTail {
            from: prior.start_offset,
            to: next.start_offset,
        });
    }
    Ok(inspection)
}

fn inspect_empty_reanchor(
    load: &SegmentLoad<'_>,
    planned: &[PlannedSegment],
    evidence: &WalRecoveryEvidence,
    storage: &ReadOnlyStorage,
    directory: &Path,
    (to, tiered_floor): (u64, Option<u64>),
    wal: &PartitionPersistence<ReadOnlyStorage>,
) -> Result<Option<SegmentRepair>, SegmentInspectionError> {
    let old_start = match planned {
        [front] if front.segment.size.as_bytes_u64() == 0 => Some(front.segment.start_offset),
        // Boot plants at the checkpoint cursor if recovery swept every log.
        [] => load.checkpoint.map(|cursor| cursor.next_offset),
        _ => None,
    };
    let Some(from) = old_start.filter(|&start| start < to) else {
        return Ok(None);
    };
    if let Some(chain) = &evidence.chain {
        SegmentChain::inspect_empty_front_trim(
            load.identity.partition_path,
            chain,
            from,
            to,
            tiered_floor,
        )
        .map_err(|source| {
            load.identity
                .refusal(PartitionRecoveryRefusal::EmptyReanchorConflict {
                    old_start: from,
                    new_start: to,
                    source,
                })
        })?;
    }
    // The WAL can restore the old public log only in the overlay. An orphan
    // sidecar directory also survives the best-effort scratch sweep.
    let paths = [
        (from, LOG_EXTENSION),
        (from, INDEX_EXTENSION),
        (from, ANCHOR_EXTENSION),
        (to, LOG_EXTENSION),
        (to, INDEX_EXTENSION),
    ]
    .into_iter()
    .map(|(offset, extension)| directory.join(format!("{offset:020}.{extension}")))
    .chain(wal.recovered_reanchor_path(to));
    for path in paths {
        storage
            .check_file_or_absent(&path)
            .map_err(|source| SegmentInspectionError::ReanchorPath { path, source })?;
    }
    Ok(Some(SegmentRepair::ReanchorEmpty { from, to }))
}

pub(super) async fn replace_projected_file(
    storage: &ReadOnlyStorage,
    directory: &Path,
    name: &str,
    contents: &[u8],
) -> io::Result<()> {
    let staging = directory.join(format!("{name}{STAGING_SUFFIX}"));
    match storage.remove_file(&staging).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut file = storage.open(&staging, OpenMode::CreateWriteOnly).await?;
    file.write_aligned(0, Owned::copy_from_slice(contents))
        .await?;
    file.sync().await?;
    storage.rename(&staging, &directory.join(name)).await?;
    storage.sync_directory(directory).await
}

const fn inspection_identity<'a>(
    storage: &'a WalStorage,
    namespace: IggyNamespace,
    partition_path: &'a str,
) -> PartitionIdentity<'a> {
    PartitionIdentity {
        storage,
        partition_path,
        stream_id: namespace.stream_id(),
        topic_id: namespace.topic_id(),
        partition_id: namespace.partition_id(),
    }
}

async fn inspect_plan(
    load: &SegmentLoad<'_>,
    files: SegmentFiles,
    evidence: &WalRecoveryEvidence,
    recovery_plan: SegmentPlan,
) -> Result<SegmentInspection, SegmentInspectionError> {
    let SegmentPlan {
        planned,
        first_start,
        stems_without_log,
        swept,
        trimmed,
        tiered,
        mut scratch,
    } = recovery_plan;
    let mut inspection = SegmentInspection {
        remote_segments: tiered,
        missing_chain: files == SegmentFiles::TieredLogs && evidence.chain.is_none(),
        untrimmed_chain: files == SegmentFiles::TieredLogs
            && evidence
                .chain
                .as_ref()
                .is_some_and(|chain| chain.trim_point().is_none()),
        first_start,
        front: planned_front(&planned, load.checkpoint),
        first_gap_start: planned.first().and_then(|plan| plan.gap_start),
        stems_without_log,
        repairs: swept
            .into_iter()
            .map(|path| SegmentRepair::Sweep { path })
            .chain(
                trimmed
                    .into_iter()
                    .map(|start_offset| SegmentRepair::TrimResidue { start_offset }),
            )
            .collect(),
        ..SegmentInspection::default()
    };
    if inspection.missing_chain {
        inspection.local_sealed = planned
            .iter()
            .rev()
            .skip(1)
            .filter(|plan| plan.segment.size.as_bytes_u64() > 0 && plan.segment.sealed)
            .map(|plan| (plan.segment.start_offset, plan.segment.end_offset))
            .rev()
            .collect();
    }
    if let Some(chain) = evidence.chain.as_ref().filter(|chain| chain.torn_tail) {
        let from = file_len(
            load.identity.storage,
            &chain_path(load.identity.partition_path),
        )
        .await?;
        inspection.repairs.push(SegmentRepair::CutChain {
            from,
            to: chain.valid_len,
        });
    }
    for plan in &planned {
        inspect_planned_segment(
            load.identity,
            load.checkpoint,
            plan,
            &mut inspection,
            &mut scratch,
        )
        .await?;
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
    let on_disk = plan.raw_messages_size;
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
            let index_on_disk = file_len(identity.storage, &plan.index_path).await?;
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
        return Ok(());
    }
    inspection
        .verified_prefixes
        .push((PathBuf::from(&plan.messages_path), served, start_offset));
    let walked = match plan.verified {
        Some(verified) => verified,
        None => verify_batches(identity, plan, scratch).await?,
    };
    inspection.batches += walked.batches;
    inspection.messages += walked.messages;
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
        }
        walked.record(header.message_count);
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
            Self::TrimResidue { start_offset } => write!(
                f,
                "remove retired local segment {start_offset} and its sidecars"
            ),
            Self::ReanchorEmpty { from, to } => {
                write!(f, "move empty segment {from} to reserved offset {to}")
            }
            Self::MoveWalTail { from, to } => {
                write!(f, "move WAL tail off sealed segment {from} to {to}")
            }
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
