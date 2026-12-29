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

#[cfg(test)]
use super::DAMAGED_MERGE_INPUTS;
use super::{
    CheckpointSizes, IggySnapshot, MERGE_BYTES_PER_SECOND, MergeResult, MergeStop, RunningMerge,
    SNAPSHOT_CHUNK_BYTES, SNAPSHOT_TRAILER_LEN, SnapshotCoordinator, SnapshotIo, SnapshotPayload,
    WrittenFile, checkpoint_checksum, failed_ahead_of_rename, is_passing_read_error, split_trailer,
    split_trailer_in_steps, temporary_path, write_snapshot_file,
};
use crate::stm::segment::{
    MergeCounts, MergeInput, SegmentCounts, SegmentEncoder, SegmentFold, SegmentMerge,
    StreamSegmentRef, first_merge_input, segment_file_name,
};
use crate::stm::snapshot::{MetadataCapture, Snapshot, SnapshotError};
use crate::stm::stream::StreamSnapshot;
#[cfg(any(test, feature = "simulator"))]
use crate::stm::stream::{StreamsCapture, StreamsSnapshot};
use ahash::AHashSet;
use message_bus::MessageBus;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

/// The streams of the segment files that `segments` lists, oldest first, with
/// what the files hold. The files are beside `root`, and one is in memory at a
/// time.
///
/// # Errors
/// What [`verify_listed_once`] and [`fold_segment`] return.
pub(super) async fn fold_segments(
    root: &Path,
    segments: &[StreamSegmentRef],
    read: impl AsyncFn(&Path) -> io::Result<Vec<u8>>,
) -> Result<(Vec<(usize, StreamSnapshot)>, SegmentCounts), SnapshotError> {
    verify_listed_once(segments)?;
    let mut fold = SegmentFold::default();
    for segment in segments.iter().rev() {
        let path = root.with_file_name(segment.file_name());
        fold_segment(&mut fold, read(&path).await, segment).map_err(|source| {
            SnapshotError::ReferencedSegment {
                path,
                source: Box::new(source),
            }
        })?;
    }
    let counts = fold.counts();
    Ok((fold.finish(), counts))
}

/// Fold in the file that `segment` lists.
///
/// # Errors
/// [`SnapshotError::Io`] if the file cannot be read, else what
/// [`listed_segment_payload`] and [`SegmentFold::add`] return.
fn fold_segment(
    fold: &mut SegmentFold,
    file: io::Result<Vec<u8>>,
    segment: &StreamSegmentRef,
) -> Result<(), SnapshotError> {
    fold.add(listed_segment_payload(&file?, segment)?)
}

/// The streams of `payloads`, oldest first, with what the payloads hold. Each
/// is the payload of the file that the entry of `segments` at its position
/// lists. With `io`, the fold yields after each payload.
///
/// # Errors
/// What [`verify_listed_once`], [`verify_segment_len`],
/// [`verify_segment_checksum`] and [`SegmentFold::add`] return.
pub(super) async fn fold_segment_payloads(
    segments: &[StreamSegmentRef],
    payloads: &[Vec<u8>],
    io: Option<&SnapshotIo>,
) -> Result<(Vec<(usize, StreamSnapshot)>, SegmentCounts), SnapshotError> {
    verify_listed_once(segments)?;
    let mut fold = SegmentFold::default();
    for (segment, payload) in segments.iter().zip(payloads).rev() {
        verify_segment_len(segment, payload.len() + SNAPSHOT_TRAILER_LEN)?;
        verify_segment_checksum(segment, checkpoint_checksum(payload))?;
        fold.add(payload)?;
        if let Some(io) = io {
            io.yield_between_chunks().await;
        }
    }
    let counts = fold.counts();
    Ok((fold.finish(), counts))
}

/// Refuses a list that names a segment file twice.
///
/// # Errors
/// [`SnapshotError::InvalidState`] for an id that is listed twice.
fn verify_listed_once(segments: &[StreamSegmentRef]) -> Result<(), SnapshotError> {
    let mut listed = AHashSet::with_capacity(segments.len());
    if !segments.iter().all(|segment| listed.insert(segment.id)) {
        return Err(SnapshotError::InvalidState(
            "a root lists a segment file twice",
        ));
    }
    Ok(())
}

/// The payload of `file`, the bytes of the segment file that `segment` lists.
///
/// # Errors
/// What [`verify_segment_len`], [`split_trailer`] and
/// [`verify_segment_checksum`] return, checked in that order.
pub(super) fn listed_segment_payload<'a>(
    file: &'a [u8],
    segment: &StreamSegmentRef,
) -> Result<&'a [u8], SnapshotError> {
    verify_segment_len(segment, file.len())?;
    let (payload, checksum) = split_trailer(file)?;
    verify_segment_checksum(segment, checksum)?;
    Ok(payload)
}

/// As [`listed_segment_payload`], with the payload hashed `chunk_bytes` at a
/// time and a yield after each chunk, see [`split_trailer_in_steps`].
///
/// # Errors
/// What [`listed_segment_payload`] returns, checked in the same order.
pub(super) async fn listed_segment_payload_in_steps<'a>(
    file: &'a [u8],
    segment: &StreamSegmentRef,
    io: &SnapshotIo,
    chunk_bytes: usize,
) -> Result<&'a [u8], SnapshotError> {
    verify_segment_len(segment, file.len())?;
    let (payload, checksum) = split_trailer_in_steps(file, io, chunk_bytes).await?;
    verify_segment_checksum(segment, checksum)?;
    Ok(payload)
}

/// Refuses a segment file of `len` bytes unless `segment` lists that length.
///
/// # Errors
/// [`SnapshotError::InvalidState`] for another length than the listed one.
const fn verify_segment_len(segment: &StreamSegmentRef, len: usize) -> Result<(), SnapshotError> {
    if len as u64 != segment.len {
        return Err(SnapshotError::InvalidState(
            "a segment file is not as long as its root lists",
        ));
    }
    Ok(())
}

/// Refuses `checksum`, the checksum of a segment payload, unless `segment`
/// lists it.
///
/// # Errors
/// [`SnapshotError::ChecksumMismatch`] for another checksum than the listed
/// one.
const fn verify_segment_checksum(
    segment: &StreamSegmentRef,
    checksum: u128,
) -> Result<(), SnapshotError> {
    if checksum != segment.checksum {
        return Err(SnapshotError::ChecksumMismatch {
            expected: segment.checksum,
            actual: checksum,
        });
    }
    Ok(())
}

impl<M> SnapshotCoordinator<M> {
    /// Record the root of the last checkpoint: its op, the checksum of its bytes,
    /// the format version that it carries, the segment files it lists and
    /// `counts`, what those files hold.
    ///
    /// A segment that the old root listed and this one does not becomes a
    /// leftover. A segment that this root lists is no leftover, and the id of
    /// the next segment file is above its id.
    pub(super) fn set_last_checkpoint(
        &self,
        checkpoint_op: u64,
        checkpoint_checksum: u128,
        format_version: u32,
        segments: Vec<StreamSegmentRef>,
        counts: SegmentCounts,
    ) {
        let mut listed = self.checkpoint_segments.borrow_mut();
        let mut leftover = self.leftover_segments.borrow_mut();
        leftover.extend(listed.iter().map(|segment| segment.id));
        for segment in &segments {
            let _: bool = leftover.remove(&segment.id);
            self.next_segment_id
                .set(self.next_segment_id.get().max(segment.id.saturating_add(1)));
        }
        *listed = segments;
        self.checkpoint_counts.set(counts);
        self.checkpoint_format_version.set(format_version);
        self.last_checkpoint
            .set((checkpoint_op, checkpoint_checksum));
    }

    /// Remove the file of each leftover segment. A file that is already gone
    /// counts as removed. A file that stays keeps its id for the next call.
    ///
    /// A caller that holds `checkpoint_lock` may call it at any time, also
    /// after a write that failed. The recorded root lists no leftover. While
    /// `root_on_disk_unknown` is set, the root on disk can be another root,
    /// which can list the ids below `unknown_root_ids_end`: those files stay.
    /// So a file goes only when no root that can be on disk lists it. The
    /// lock keeps out a writer whose segment files still wait for their root.
    ///
    /// The directory is not persisted. A power loss can bring back a removed
    /// file, which the next boot removes.
    pub(super) async fn remove_leftover_segments(&self) {
        let first_removable = if self.root_on_disk_unknown.get() {
            self.unknown_root_ids_end.get()
        } else {
            0
        };
        let leftover: Vec<u64> = self
            .leftover_segments
            .borrow()
            .range(first_removable..)
            .copied()
            .collect();
        let root = self.snapshot_path();
        for id in leftover {
            let segment_path = root.with_file_name(segment_file_name(id));
            // A write that stopped ahead of its rename left the temporary file.
            let mut removed = true;
            for path in [temporary_path(&segment_path), segment_path] {
                if let Err(error) = self.io.remove(&path).await
                    && error.kind() != io::ErrorKind::NotFound
                {
                    warn!(target: "metadata::impls::metadata", path = %path.display(), %error, "a leftover segment file was not removed");
                    removed = false;
                }
            }
            if removed {
                let _: bool = self.leftover_segments.borrow_mut().remove(&id);
            }
        }
    }

    /// Write the segment files of `capture`, then its root. Returns the
    /// checksum of the root, which [`Self::write_root`] records, with the
    /// sizes of what was written.
    ///
    /// The root adopts a waiting merge, see [`Self::adopt_merge`]. The result
    /// is consumed once the root write returns `Ok`. Its inputs stay listed
    /// in the reference until then.
    ///
    /// A write that fails after the adoption makes the result void, see
    /// [`Self::void_merge`], while the root on disk is known to be the
    /// reference. Its outputs then go with the files of the failed write, so
    /// a retry on a full disk has their space. While the root on disk can be
    /// another root, the result waits: that root can list the outputs.
    ///
    /// The root of a capture without a floor builds on no file of the
    /// reference, so a waiting merge is void for it. Once that root is
    /// recorded, no file that a reader met is listed, and
    /// `listed_segment_unreadable` is cleared. A failed write keeps it.
    ///
    /// # Errors
    /// What [`Self::write_segment`], [`MetadataCapture::list_segments`] and
    /// [`Self::write_root`] return. The files that were written are leftovers
    /// then, for [`Self::remove_leftover_segments`].
    pub(super) async fn write_capture(
        &self,
        mut capture: MetadataCapture,
    ) -> Result<(u128, CheckpointSizes), SnapshotError> {
        let checkpoint_op = capture.sequence_number;
        let format_version = capture.version;
        // Read from the capture, never from `listed_segment_unreadable`: a
        // reader can set that between the capture and this write. Changes on
        // an empty list would lose every older stream.
        let builds_on_reference = capture.floor.is_some();
        let changes = std::mem::take(&mut capture.changes);
        let mut sizes = CheckpointSizes {
            changed_streams: changes.len(),
            ..CheckpointSizes::default()
        };
        let mut encoder = SegmentEncoder::new(changes, self.segment_bytes_max.get());
        let (mut segments, reference_entries) = if builds_on_reference {
            (
                self.checkpoint_segments.borrow().clone(),
                self.checkpoint_counts.get().entries,
            )
        } else {
            (Vec::new(), 0)
        };
        // Consumed or made void below only if adopted here: a merge that ends
        // during the writes below waits for the next checkpoint.
        let adopted = self.adopt_merge(&mut segments);
        // The new files hold one entry for each change. An adopted merge took
        // the entries that it dropped out of the files of the reference.
        let counts = SegmentCounts {
            entries: reference_entries.saturating_sub(adopted.unwrap_or(0)) + sizes.changed_streams,
            streams: capture.stream_count,
        };
        // One result for every failure after the adoption.
        let written = async {
            let mut run = None;
            while encoder.has_file() {
                let segment = self
                    .write_segment(run, &mut encoder, &self.leftover_segments)
                    .await?;
                run = Some(segment.run);
                sizes.segment_bytes += segment.len;
                segments.push(segment);
            }
            sizes.listed_segments = segments.len();
            capture.list_segments(segments.clone())?;
            self.write_root(
                checkpoint_op,
                format_version,
                capture.into_encoder(),
                segments,
                counts,
            )
            .await
        }
        .await;
        if adopted.is_some() {
            if written.is_ok() {
                let _: Option<MergeResult> = self.merge_result.take();
            } else if !self.root_on_disk_unknown.get() {
                self.void_merge();
            }
        }
        let root = written?;
        if !builds_on_reference {
            self.listed_segment_unreadable.set(false);
        }
        sizes.root_bytes = root.len;
        Ok((root.checksum, sizes))
    }

    /// Put the outputs of the waiting merge in place of its inputs in
    /// `segments`, the list that a root builds on: the list of the reference,
    /// or no file for a capture of every stream. Returns the entries of the
    /// inputs that the merge dropped, `None` if it adopted no merge.
    ///
    /// The result is void when its inputs are not adjacent and in order in
    /// `segments`, or when it dropped the removed entries and its inputs do
    /// not start the list, see [`Self::void_merge`].
    fn adopt_merge(&self, segments: &mut Vec<StreamSegmentRef>) -> Option<usize> {
        {
            let waiting = self.merge_result.borrow();
            let result = waiting.as_ref()?;
            let start = segments
                .iter()
                .position(|segment| result.inputs.first() == Some(segment))
                .filter(|&start| {
                    segments[start..].starts_with(&result.inputs)
                        && (result.keeps_removed || start == 0)
                });
            if let Some(start) = start {
                let end = start + result.inputs.len();
                // The splice happens when the iterator drops.
                drop(segments.splice(start..end, result.outputs.iter().copied()));
                return Some(result.dropped_entries);
            }
        }
        self.void_merge();
        None
    }

    /// Drop the waiting merge result. Its outputs become leftovers. The
    /// recorded list never held them, and no file that another root on disk
    /// can list goes, see [`Self::remove_leftover_segments`].
    fn void_merge(&self) {
        if let Some(void) = self.merge_result.take() {
            self.leftover_segments
                .borrow_mut()
                .extend(void.outputs.iter().map(|segment| segment.id));
        }
    }

    /// Write each of `payloads` to a new segment file, then the root of
    /// `snapshot` that lists those files in place of its streams. Returns
    /// what [`Self::write_root`] returns.
    ///
    /// `payloads` are the payloads of the files that `snapshot.segments`
    /// lists, the list of the root they came with. A file keeps the run
    /// grouping of its entry there.
    ///
    /// # Errors
    /// What [`Self::write_segment`], [`MetadataSnapshot::encode_root`] and
    /// [`Self::write_root`] return. The files that were written are leftovers
    /// then, for [`Self::remove_leftover_segments`].
    pub(super) async fn write_segmented_snapshot(
        &self,
        snapshot: &mut IggySnapshot,
        payloads: Vec<Vec<u8>>,
    ) -> Result<WrittenFile, SnapshotError> {
        let mut segments: Vec<StreamSegmentRef> = Vec::with_capacity(payloads.len());
        // The run of the file before, in the list that came and in `segments`.
        // The files of one run are adjacent in a list.
        let mut run_before: Option<(u64, u64)> = None;
        for (listed, payload) in snapshot.segments.iter().zip(payloads) {
            let continued = run_before
                .filter(|(listed_run, _)| *listed_run == listed.run)
                .map(|(_, run)| run);
            let segment = self
                .write_segment(continued, payload.as_slice(), &self.leftover_segments)
                .await?;
            run_before = Some((listed.run, segment.run));
            segments.push(segment);
        }
        let root = snapshot.snapshot.encode_root(&segments)?;
        self.write_root(
            snapshot.sequence_number(),
            snapshot.snapshot.version,
            root,
            segments,
            snapshot.segment_counts,
        )
        .await
    }

    /// Write `payload` to a new segment file durably and return what a root
    /// lists for it. `run` is the run that the file continues, `None` for the
    /// first file of a run. The payload goes to the file in chunks, see
    /// [`write_snapshot_file`].
    ///
    /// The id of the file goes into `ids` before the write, so a write that
    /// fails or is dropped leaves a known file. A checkpoint or an install
    /// passes the leftovers: the id stays one until
    /// [`Self::set_last_checkpoint`] records a root that lists it, or until
    /// its file is removed. A merge passes its outputs, see [`RunningMerge`].
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] once the ids are used up, else what
    /// [`write_snapshot_file`] returns.
    pub(super) async fn write_segment(
        &self,
        run: Option<u64>,
        payload: impl SnapshotPayload,
        ids: &RefCell<BTreeSet<u64>>,
    ) -> Result<StreamSegmentRef, SnapshotError> {
        let id = self.next_segment_id.get();
        let next = id
            .checked_add(1)
            .ok_or(SnapshotError::InvalidState("the segment ids are used up"))?;
        self.next_segment_id.set(next);
        let _: bool = ids.borrow_mut().insert(id);
        let path = self.snapshot_path().with_file_name(segment_file_name(id));
        // Not `IggySnapshot::write_durably`: its task under `SNAPSHOT_IO` is
        // there because every root shares one temporary path. A segment has
        // its own id, so its own path.
        let file = write_snapshot_file(&path, payload, &self.io, SNAPSHOT_CHUNK_BYTES).await?;
        Ok(StreamSegmentRef {
            id,
            run: run.unwrap_or(id),
            len: file.len,
            checksum: file.checksum,
        })
    }

    /// Write `payload` to [`Self::snapshot_path`] durably, as the root of the
    /// checkpoint at `checkpoint_op` that lists `segments`, which hold
    /// `counts`. `format_version` is the format version that `payload`
    /// carries. Then record that root with [`Self::set_last_checkpoint`].
    /// Returns its checksum, taken over the bytes as they reach the file, and
    /// its length.
    ///
    /// Every root write goes through here, except [`IggySnapshot::persist`],
    /// which only tests call. So `root_on_disk_unknown` is set
    /// whenever the root on disk can be another root than the recorded one,
    /// and `unknown_root_ids_end` is then above each id that such a root lists.
    ///
    /// # Errors
    /// What [`IggySnapshot::write_durably`] returns, or [`write_snapshot_file`]
    /// in the simulator. The record does not move then.
    pub(super) async fn write_root(
        &self,
        checkpoint_op: u64,
        format_version: u32,
        payload: impl SnapshotPayload + 'static,
        segments: Vec<StreamSegmentRef>,
        counts: SegmentCounts,
    ) -> Result<WrittenFile, SnapshotError> {
        let path = self.snapshot_path();
        // Set ahead of the await: a caller that stops waiting leaves the
        // write running, see `IggySnapshot::write_durably`. Each file that
        // `segments` lists is written by now, so its id is below the next one.
        let unknown_before = self.root_on_disk_unknown.replace(true);
        let ids_end_before = self
            .unknown_root_ids_end
            .replace(self.next_segment_id.get());
        let written = match self.io {
            SnapshotIo::Compio => IggySnapshot::write_durably(&path, payload).await,
            #[cfg(feature = "simulator")]
            _ => write_snapshot_file(&path, payload, &self.io, SNAPSHOT_CHUNK_BYTES).await,
        };
        match &written {
            // Also after an earlier write with an unknown end. That write
            // ended ahead of this rename: its task held `SNAPSHOT_IO`.
            Ok(root) => {
                self.set_last_checkpoint(
                    checkpoint_op,
                    root.checksum,
                    format_version,
                    segments,
                    counts,
                );
                self.root_on_disk_unknown.set(false);
            }
            // Not to false: an earlier write with an unknown end can have
            // replaced the root.
            Err(error) if failed_ahead_of_rename(error) => {
                self.root_on_disk_unknown.set(unknown_before);
                self.unknown_root_ids_end.set(ids_end_before);
            }
            Err(_) => {}
        }
        written
    }

    /// Merge the newest runs of the list of the reference into new segment
    /// files, see [`first_merge_input`]. Once most entries of the list are
    /// dead, merge every file, see [`SegmentCounts::merge_takes_every_file`].
    /// The result waits until a checkpoint lists its outputs in place of its
    /// inputs, see [`Self::adopt_merge`]. No merge starts while one runs or
    /// while a result waits.
    ///
    /// The inputs are read newest first, one file at a time, and each output
    /// goes to its file as soon as it is complete. So memory holds one input,
    /// the open output, and the outputs that one input completed: one, rarely
    /// two. The reads keep to [`MERGE_BYTES_PER_SECOND`] on average, on the
    /// clock of `bus`. Each input is hashed and merged in steps with a yield
    /// after each, see [`merge_listed_segment`].
    ///
    /// An input that left the list ends the merge without a log line: an
    /// install replaced the list. An input that is still listed and does not
    /// read as its listed file ends it with an error line and sets
    /// `listed_segment_unreadable`, so the root of the next checkpoint lists
    /// none of the old files. A merge that starts ahead of that root reads
    /// the input again and logs again. A read that failed with a passing
    /// error ends the merge with the error line too and leaves the list as
    /// it is, see [`is_passing_read_error`].
    pub(super) async fn merge_segments(&self, bus: &impl MessageBus, replica_id: u8) {
        let Some(running) = RunningMerge::start(self) else {
            return;
        };
        let (inputs, keeps_removed) = {
            let listed = self.checkpoint_segments.borrow();
            let start = if self.checkpoint_counts.get().merge_takes_every_file() {
                Some(0)
            } else {
                first_merge_input(&listed)
            };
            let Some(start) = start else {
                return;
            };
            (listed[start..].to_vec(), start > 0)
        };
        let started = bus.monotonic_now();
        let merged = self
            .merge_inputs(&running, &inputs, keeps_removed, bus, started)
            .await;
        let (outputs, counts) = match merged {
            Ok(Some(merged)) => merged,
            Ok(None) => return,
            Err(MergeStop::Damaged { path, error }) => {
                if !is_passing_read_error(&error) {
                    self.listed_segment_unreadable.set(true);
                }
                // Only the read of an input gives `SnapshotError::Io`. An
                // absent file is damage of the list. Another I/O error says
                // only that the file did not read.
                let message = match &error {
                    SnapshotError::Io(read) if read.kind() != io::ErrorKind::NotFound => {
                        "a listed segment file did not read, so the segment merge stopped"
                    }
                    SnapshotError::InvalidState(_)
                    | SnapshotError::Serialize(_)
                    | SnapshotError::Deserialize(_)
                    | SnapshotError::ClientTable(_)
                    | SnapshotError::ReferencedSegment { .. }
                    | SnapshotError::MissingClientTable
                    | SnapshotError::Io(_)
                    | SnapshotError::Persist { .. }
                    | SnapshotError::ChecksumMismatch { .. }
                    | SnapshotError::InvalidTrailer
                    | SnapshotError::Truncated { .. }
                    | SnapshotError::UnsupportedFormatVersion { .. }
                    | SnapshotError::IncoherentManifest { .. }
                    | SnapshotError::TransferSuperblockNotDurable { .. }
                    | SnapshotError::TransferTailExceedsJournal { .. } => {
                        "a listed segment file is damaged, so the segment merge stopped"
                    }
                };
                error!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id,
                    path = %path.display(),
                    %error,
                    "{message}"
                );
                #[cfg(test)]
                DAMAGED_MERGE_INPUTS.set(DAMAGED_MERGE_INPUTS.get() + 1);
                return;
            }
            Err(MergeStop::Failed(error)) => {
                warn!(
                    target: "iggy.metadata.diag",
                    plane = "metadata",
                    replica_id,
                    %error,
                    "segment merge failed"
                );
                return;
            }
        };
        info!(
            target: "iggy.metadata.diag",
            plane = "metadata",
            replica_id,
            input_segments = inputs.len(),
            input_bytes = inputs.iter().map(|segment| segment.len).sum::<u64>(),
            output_segments = outputs.len(),
            output_bytes = outputs.iter().map(|segment| segment.len).sum::<u64>(),
            kept_entries = counts.kept,
            dropped_entries = counts.dropped,
            time = ?bus.monotonic_now().saturating_duration_since(started),
            "segment merge completed"
        );
        running.finish(MergeResult {
            inputs,
            outputs,
            keeps_removed,
            dropped_entries: counts.dropped,
        });
    }

    /// Merge `inputs`, the newest runs of the list, into the output files of
    /// `running`. Returns the list entry of each output and the counts of
    /// the merge, or `None` once an input left the list.
    ///
    /// # Errors
    /// [`MergeStop::Damaged`] for a listed input that does not read, is not
    /// its listed file or does not merge. [`MergeStop::Failed`] for an output
    /// that is not written.
    async fn merge_inputs(
        &self,
        running: &RunningMerge<'_, M>,
        inputs: &[StreamSegmentRef],
        keeps_removed: bool,
        bus: &impl MessageBus,
        started: Instant,
    ) -> Result<Option<(Vec<StreamSegmentRef>, MergeCounts)>, MergeStop> {
        let root = self.snapshot_path();
        let mut merge = SegmentMerge::new(self.segment_bytes_max.get(), keeps_removed);
        let mut outputs = Vec::new();
        let mut read_bytes = 0;
        for input in inputs.iter().rev() {
            let path = root.with_file_name(input.file_name());
            let listed = || self.checkpoint_segments.borrow().contains(input);
            let read = self.io.read(&path).await;
            // After the await and ahead of what it returned: a file that an
            // install removed must read as a change of the list, not as damage.
            if !listed() {
                return Ok(None);
            }
            let merged = match read {
                Ok(file) => {
                    merge_listed_segment(&mut merge, &file, input, &self.io, SNAPSHOT_CHUNK_BYTES)
                        .await
                }
                Err(error) => Err(SnapshotError::from(error)),
            };
            // The merge of the file yields, and an install can replace the list
            // in a yield. A failure is damage only while the list holds the file.
            match merged {
                Ok(()) => {}
                Err(_) if !listed() => return Ok(None),
                Err(error) => return Err(MergeStop::Damaged { path, error }),
            }
            self.write_merge_outputs(running, &mut outputs, merge.take_completed())
                .await
                .map_err(MergeStop::Failed)?;
            read_bytes += input.len;
            let due = started + merge_read_time(read_bytes);
            if let Some(wait) = due.checked_duration_since(bus.monotonic_now()) {
                bus.sleep(wait).await;
            }
        }
        loop {
            let more = merge.end(SNAPSHOT_CHUNK_BYTES).map_err(MergeStop::Failed)?;
            self.io.yield_between_chunks().await;
            if !more {
                break;
            }
        }
        self.write_merge_outputs(running, &mut outputs, merge.take_completed())
            .await
            .map_err(MergeStop::Failed)?;
        Ok(Some((outputs, merge.counts())))
    }

    /// Write each of `payloads` to a new segment file of the merge that
    /// `running` holds, and append its list entry to `outputs`. The outputs
    /// of a merge are one run, under the id of the first one.
    ///
    /// # Errors
    /// What [`Self::write_segment`] returns.
    async fn write_merge_outputs(
        &self,
        running: &RunningMerge<'_, M>,
        outputs: &mut Vec<StreamSegmentRef>,
        payloads: impl IntoIterator<Item = Vec<u8>>,
    ) -> Result<(), SnapshotError> {
        for payload in payloads {
            let run = outputs.first().map(|first: &StreamSegmentRef| first.run);
            let output = self
                .write_segment(run, payload.as_slice(), &running.outputs)
                .await?;
            outputs.push(output);
        }
        Ok(())
    }
}

/// Merge `file`, the bytes of the segment file that `segment` lists, into
/// `merge`, as the input before the ones merged so far. The outputs that the
/// file completed wait in `merge`.
///
/// The payload is hashed, then merged, in steps of about `chunk_bytes` with a
/// yield after each step. So a stall follows from the step and not from the
/// size of the file. One record above `chunk_bytes` still goes out in one
/// step, see [`SegmentMerge::add`].
///
/// # Errors
/// What [`listed_segment_payload_in_steps`] returns, then what
/// [`MergeInput::new`] and [`SegmentMerge::add`] return.
pub(super) async fn merge_listed_segment(
    merge: &mut SegmentMerge,
    file: &[u8],
    segment: &StreamSegmentRef,
    io: &SnapshotIo,
    chunk_bytes: usize,
) -> Result<(), SnapshotError> {
    let payload = listed_segment_payload_in_steps(file, segment, io, chunk_bytes).await?;
    let mut input = MergeInput::new(payload)?;
    loop {
        let more = merge.add(&mut input, chunk_bytes)?;
        io.yield_between_chunks().await;
        if !more {
            return Ok(());
        }
    }
}

/// How long reading `bytes` takes at [`MERGE_BYTES_PER_SECOND`].
fn merge_read_time(bytes: u64) -> Duration {
    let nanos =
        u128::from(bytes) * Duration::from_secs(1).as_nanos() / u128::from(MERGE_BYTES_PER_SECOND);
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

/// Load the checkpoint at `root` and compare its streams section with
/// `captured`, every stream of the commit that the checkpoint was taken from.
/// The totals are left out, see [`StreamsSnapshot::without_stats`].
///
/// A checkpoint writes only the streams that changed. One that misses a
/// change still loads, with an old stream in place of the new one. This check
/// is what finds it.
///
/// # Panics
/// With `checkpoint_op`, if the checkpoint does not load. With the id of the
/// first stream that differs too, if the two sections differ.
#[cfg(any(test, feature = "simulator"))]
#[expect(
    clippy::panic,
    reason = "a checkpoint that does not match its state stops the test or the simulator run"
)]
pub(super) async fn verify_checkpoint_streams(
    root: &Path,
    checkpoint_op: u64,
    captured: StreamsCapture,
    io: &SnapshotIo,
) {
    let loaded = match IggySnapshot::load_using(root, async |path| io.read(path).await).await {
        Ok((snapshot, _)) => snapshot.snapshot.streams,
        Err(error) => panic!("the checkpoint at op {checkpoint_op} does not load: {error}"),
    };
    let Some(loaded) = loaded.map(StreamsSnapshot::without_stats) else {
        panic!("the checkpoint at op {checkpoint_op} holds no streams section");
    };
    let captured = StreamsSnapshot::from(captured).without_stats();
    let first_difference = captured
        .items
        .iter()
        .zip(&loaded.items)
        .find(|(captured, loaded)| !encodes_alike(captured, loaded))
        .map(|(captured, loaded)| captured.0.min(loaded.0))
        .or_else(|| {
            // One list starts with the other: the first stream after it.
            let shared = captured.items.len().min(loaded.items.len());
            let extra = captured
                .items
                .get(shared)
                .or_else(|| loaded.items.get(shared));
            extra.map(|(stream_id, _)| *stream_id)
        });
    if let Some(stream_id) = first_difference {
        panic!(
            "the checkpoint at op {checkpoint_op} does not hold stream {stream_id} as its \
             state does"
        );
    }
    let without_streams = |section: StreamsSnapshot| StreamsSnapshot {
        items: Vec::new(),
        ..section
    };
    assert!(
        encodes_alike(&without_streams(captured), &without_streams(loaded)),
        "the checkpoint at op {checkpoint_op} differs from its state outside its streams"
    );
}

/// Whether `left` and `right` encode to the same bytes. An encode error
/// counts as a difference.
#[cfg(any(test, feature = "simulator"))]
fn encodes_alike<T: serde::Serialize>(left: &T, right: &T) -> bool {
    matches!(
        (rmp_serde::to_vec(left), rmp_serde::to_vec(right)),
        (Ok(left), Ok(right)) if left == right
    )
}
