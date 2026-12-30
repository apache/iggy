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

use super::{
    DeleteTenure, IggyPartition, LocalEnvelope, ObjectDeletes, RunningObjectDelete,
    TIERING_RETRY_BACKOFF_BASE_MICROS, TIERING_RETRY_BACKOFF_MAX_SHIFT,
};
use crate::chain_rebuild::ConsumerBarrier;
use crate::long_term_rewrite::LongTermRewrites;
use crate::object_delete::{RETIRED_SEGMENTS_PER_TURN, RetiredSegment};
use crate::segment::{Segment, SegmentLocation};
use crate::segment_chain::SegmentRecord;
use crate::{ObjectDeleteProgress, PartitionsConfig, RemoteSegments};
use consensus::Consensus;
use iggy_common::{IggyError, IggyTimestamp};
use iggy_object_store::{ObjectPrefix, TierScope};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::poll::PollHistoryId;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{debug, error, warn};

// A result waiting on file-lane admission is not an indefinite permission to unlink.
const EVICTION_PROOF_MAX_AGE: Duration = Duration::from_secs(5);

pub(super) struct EvictionCheck {
    record: SegmentRecord,
    prefix: ObjectPrefix,
    history: PollHistoryId,
    store: Rc<RemoteSegments>,
    answer: Rc<Cell<Option<Result<Instant, ()>>>>,
    _scope: TierScope,
}

impl EvictionCheck {
    fn fresh(&self, verified_at: Instant) -> bool {
        self.store
            .runtime()
            .now()
            .saturating_duration_since(verified_at)
            < EVICTION_PROOF_MAX_AGE
    }
}

const MICROS_PER_SEC: u64 = 1_000_000;

/// The shortest time that [`IggyPartition::upload_demand`] takes a rate over.
const SHORTEST_FILL_MICROS: u64 = MICROS_PER_SEC;

/// What the uploads of a partition have to read, see
/// [`IggyPartition::upload_demand`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadDemand {
    /// The rate at which the partition fills segments, twice that while more
    /// than one of them waits.
    pub bytes_per_sec: u64,
    /// The bytes of one segment, `0` while the next one is late to seal and
    /// none waits.
    pub segment_bytes: u64,
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The segment the primary uploads next: the oldest sealed one that is
    /// still local and above the tiered floor.
    ///
    /// `None` when there is none, and also while that segment has no usable
    /// record: its hash from disk is still being taken, or an advance
    /// contradicted it. A younger segment never goes first, so a seal does not
    /// overtake a backlog. The caller checks that this replica is the primary.
    #[must_use]
    pub fn next_segment_upload(&self) -> Option<crate::SegmentUpload> {
        let slot = self.oldest_unuploaded_segment()?;
        let (segment, storage) = (&self.log.segments()[slot], &self.log.storages()[slot]);
        let record = self.undisputed_segment_record(segment)?;
        let (log_path, index_path) = storage.segment_and_index_paths();
        Some(crate::SegmentUpload {
            disk_io: self.disk_io(),
            prefix: self.object_prefix()?,
            record,
            log_path: log_path?,
            index_path: index_path?,
        })
    }

    /// Start the next upload, when this replica is the primary, applied every
    /// command committed before its view started, and none is in flight. The
    /// caller runs it under the returned scope and hands the result to
    /// [`Self::finish_segment_upload`] with the returned attempt.
    ///
    /// A replica that is no longer the primary cancels the upload it started,
    /// so a scan of a demoted replica is what stops its job.
    pub fn begin_segment_upload(&mut self) -> Option<crate::StartedSegmentUpload> {
        self.begin_segment_upload_if(|_| true)
    }

    /// [`Self::begin_segment_upload`], unless `admit` refuses the segment's
    /// size in bytes. `admit` is asked last, and only about an upload that
    /// would start, so a slot it gives away goes to a started upload. A
    /// refusal leaves the segment for a later call.
    pub fn begin_segment_upload_if(
        &mut self,
        admit: impl FnOnce(u64) -> bool,
    ) -> Option<crate::StartedSegmentUpload> {
        if !self.consensus.is_primary() || !self.consensus.is_normal() {
            self.segment_upload = None;
            self.upload_cursor = None;
            return None;
        }
        if !self.state_machines_current() {
            return None;
        }
        if self.segment_upload.is_some() {
            return None;
        }
        let upload = self.next_segment_upload()?;
        // A segment whose advance cannot be sent stays local: storing it
        // would spend disk reads on bytes no replica may evict.
        if self.floor_advance_over(&upload.record).is_none() {
            self.request_owed_trim_point();
            return None;
        }
        if !admit(upload.record.size) {
            return None;
        }
        let scope = iggy_object_store::TierScope::new();
        let token = scope.token();
        self.segment_upload_attempts += 1;
        let attempt = crate::SegmentUploadAttempt(self.segment_upload_attempts);
        self.segment_upload = Some((attempt, scope, upload.record.start_offset));
        Some((upload, token, attempt))
    }

    /// Ask the tiering lane for the trim point below the first segment when
    /// the chain lacks it: the truncation an advance waits for is committed
    /// only from a recorded trim point, and nothing else wakes an idle lane
    /// for it.
    pub(super) fn request_owed_trim_point(&mut self) {
        let owed = self
            .recordable_trim_point()
            .is_some_and(|removed| self.chain_trim_point() < Some(removed));
        if owed && let Some(prefix) = self.object_prefix() {
            self.request_tiering(prefix);
            self.notify_io();
        }
    }

    /// The upload this partition waits for the result of.
    ///
    /// A result of any other attempt is stale: its upload was cancelled, and
    /// the segment may be on its way again under a later attempt.
    #[must_use]
    pub fn segment_upload_attempt(&self) -> Option<crate::SegmentUploadAttempt> {
        self.segment_upload
            .as_ref()
            .filter(|(_, scope, _)| !scope.is_cancelled())
            .map(|(attempt, _, _)| *attempt)
    }

    /// Take the result of upload `attempt`, of the segment in `record`.
    /// Returns the advance to commit when the segment is stored and this
    /// replica is still the primary that started the upload, with every
    /// command committed before its view started applied.
    ///
    /// A store that held the segment already with a larger largest timestamp
    /// holds the newest message's. Every replica evicts the segment once the
    /// advance applies, and keeps only its record, so the advance waits until
    /// this replica's chain and segment carry the store's value:
    /// [`Self::pending_floor_advance`] offers it from then on.
    ///
    /// The result of an attempt other than the one in flight changes nothing.
    /// A failure leaves the segment local, so a later scan offers it again. A
    /// failure that no retry changes is reported: the segment and everything
    /// after it stay out of the store until someone repairs it.
    ///
    /// An upload whose segment left the list while it ran yields no advance,
    /// and its objects are queued for their delete.
    pub fn finish_segment_upload(
        &mut self,
        attempt: crate::SegmentUploadAttempt,
        record: &crate::segment_chain::SegmentRecord,
        outcome: &crate::UploadOutcome,
    ) -> Option<crate::tiered_floor::AdvanceTieredFloor> {
        if self.segment_upload_attempt() != Some(attempt) {
            return None;
        }
        self.segment_upload = None;
        let listed = self
            .log
            .segments()
            .binary_search_by_key(&record.start_offset, |segment| segment.start_offset)
            .is_ok();
        if !listed {
            // Retention removed the segment while its upload ran. An advance
            // over it would tell every replica the store holds a segment that
            // is gone, and a failed upload can still have stored its `.log`.
            self.retire_segment_objects(
                record.start_offset,
                record.end_offset,
                IggyTimestamp::now(),
            );
            return None;
        }
        match outcome {
            Ok(Ok(stored)) if self.state_machines_current() => {
                if let Some(max_timestamp) = stored.larger_max_timestamp {
                    self.record_stored_max_timestamp(record, max_timestamp);
                }
                self.note_segment_uploaded(record)
            }
            Ok(Ok(_)) | Err(_) => None,
            Ok(Err(failure)) => {
                if failure.is_transient() {
                    warn!(
                        target: "partitions::iggy_partition",
                        namespace_raw = self.namespace().inner(),
                        start_offset = record.start_offset,
                        %failure,
                        "segment upload failed and is tried again"
                    );
                } else {
                    error!(
                        target: "partitions::iggy_partition",
                        namespace_raw = self.namespace().inner(),
                        start_offset = record.start_offset,
                        %failure,
                        "segment upload cannot succeed, and holds back every later segment"
                    );
                }
                None
            }
        }
    }

    /// Have the tiering lane record `max_timestamp`, the larger largest
    /// timestamp the store holds the segment of `record` with, which holds
    /// back its advance until then.
    fn record_stored_max_timestamp(
        &mut self,
        record: &crate::segment_chain::SegmentRecord,
        max_timestamp: u64,
    ) {
        let Some(chain) = self.segment_chain.as_mut() else {
            return;
        };
        chain.note_stored_max_timestamp(record, max_timestamp);
        if let Some(prefix) = self.object_prefix() {
            self.request_tiering(prefix);
            self.notify_io();
        }
    }

    /// Stop the upload in flight, as a partition does on its way out.
    pub fn cancel_segment_upload(&mut self) {
        self.segment_upload = None;
    }

    /// Whether a segment became uploadable since the last call. Only a
    /// primary asks for a pass, since only a primary uploads.
    pub fn take_upload_wanted(&self) -> bool {
        self.upload_wanted.take()
    }

    pub(super) fn want_upload(&self) {
        if self.consensus.is_primary() {
            self.upload_wanted.set(true);
        }
    }

    /// The slot of the oldest sealed segment that is still local and above
    /// the tiered floor.
    fn oldest_unuploaded_segment(&self) -> Option<usize> {
        let from = self
            .first_slot_above_floor()
            .max(self.slot_after_uploaded());
        self.log.segments()[from..]
            .iter()
            .position(waits_for_upload)
            .map(|slot| from + slot)
    }

    /// The slot of the first segment that holds an offset above the tiered
    /// floor, found without walking the history below it.
    fn first_slot_above_floor(&self) -> usize {
        let Some(floor) = self.tiered_floor() else {
            return 0;
        };
        let segments = self.log.segments();
        let after = segments.partition_point(|segment| segment.start_offset <= floor);
        match after.checked_sub(1) {
            Some(last) if segments[last].end_offset > floor => last,
            _ => after,
        }
    }

    /// The slot after the segments [`Self::upload_cursor`] covers, or `0`
    /// when the cursor does not describe the segment list.
    ///
    /// The cursor is trusted only while the segment that ends right before it
    /// is still marked as stored: a segment list rebuilt from disk marks
    /// every segment local again, and those have to be offered again.
    pub(super) fn slot_after_uploaded(&self) -> usize {
        let Some(cursor) = self.upload_cursor.map(NonZeroU64::get) else {
            return 0;
        };
        let segments = self.log.segments();
        let slot = segments.partition_point(|segment| segment.start_offset < cursor);
        let stands = slot.checked_sub(1).is_some_and(|last| {
            segments[last].location != SegmentLocation::Local
                && segments[last].end_offset.checked_add(1) == Some(cursor)
        });
        if stands { slot } else { 0 }
    }

    /// What the uploads of this primary have to read at `now` to keep up with
    /// its sends: the rate at which its newest sealed segment filled, doubled
    /// while more than one segment waits.
    ///
    /// A fill shorter than `SHORTEST_FILL_MICROS` says too little, so the
    /// segments sealed before it count until they cover that time. Once no
    /// segment waits and the next one takes longer to seal than that fill, its
    /// longer time counts, so the rate falls for as long as nothing seals.
    ///
    /// Nothing on a replica that uploads nothing, and before the first seal.
    #[must_use]
    pub fn upload_demand(&self, now: IggyTimestamp) -> UploadDemand {
        if !self.is_tiered() || !self.consensus.is_primary() {
            return UploadDemand::default();
        }
        let segments = self.log.segments();
        let Some(newest) = segments.iter().rposition(|segment| segment.sealed) else {
            return UploadDemand::default();
        };
        let sealed_at = segments[newest].end_timestamp;
        let mut bytes = 0;
        let (mut rate, mut filled_in) = (0, SHORTEST_FILL_MICROS);
        for segment in segments[..=newest].iter().rev() {
            bytes += u128::from(segment.size.as_bytes_u64());
            let span = sealed_at.saturating_sub(segment.start_timestamp);
            let counted = span.max(SHORTEST_FILL_MICROS);
            let over_span = bytes * u128::from(MICROS_PER_SEC) / u128::from(counted);
            if over_span > rate {
                (rate, filled_in) = (over_span, counted);
            }
            // No start means that the span is not known.
            if span >= SHORTEST_FILL_MICROS || segment.start_timestamp == 0 {
                break;
            }
        }
        let mut segment_bytes = segments[newest].size.as_bytes_u64();
        match self.oldest_unuploaded_segment() {
            Some(oldest) if segments[oldest + 1..].iter().any(waits_for_upload) => rate *= 2,
            Some(_) => {}
            None => {
                let unsealed_for = now.as_micros().saturating_sub(sealed_at);
                if unsealed_for > filled_in {
                    rate = rate * u128::from(filled_in) / u128::from(unsealed_for);
                    segment_bytes = 0;
                }
            }
        }
        UploadDemand {
            bytes_per_sec: u64::try_from(rate).unwrap_or(u64::MAX),
            segment_bytes,
        }
    }

    /// How far this primary's uploads are behind at `now`: the age of the
    /// newest message in the oldest segment that waits for its upload.
    ///
    /// `None` on a replica that uploads nothing, and when no segment waits.
    /// A segment sealed without a known timestamp counts as no lag, as it
    /// counts as not expired.
    #[must_use]
    pub fn upload_lag(&self, now: IggyTimestamp) -> Option<Duration> {
        if !self.is_tiered() || !self.consensus.is_primary() {
            return None;
        }
        let segment = &self.log.segments()[self.oldest_unuploaded_segment()?];
        if segment.max_timestamp == 0 {
            return None;
        }
        Some(Duration::from_micros(
            now.as_micros().saturating_sub(segment.max_timestamp),
        ))
    }

    /// Whether this primary holds a sealed segment that the local envelope
    /// would evict at `now`, were it uploaded: the leading local segments are
    /// outside the envelope up to one that is above the tiered floor.
    ///
    /// Judged against the envelope the segment cleaner last resolved, so it
    /// is `false` until the first eviction pass.
    #[must_use]
    pub fn eviction_awaits_upload(&self, now: IggyTimestamp) -> bool {
        let Some(envelope) = self.local_envelope else {
            return false;
        };
        if !self.is_tiered() || !self.consensus.is_primary() {
            return false;
        }
        let Some((_, sealed)) = self.log.segments().split_last() else {
            return false;
        };
        let floor = self.tiered_floor();
        let local = || {
            sealed
                .iter()
                .filter(|segment| segment.location != SegmentLocation::Remote)
        };
        let mut local_bytes: u64 = local().map(|segment| segment.size.as_bytes_u64()).sum();
        for segment in local() {
            let outside = segment.is_expired(now, envelope.age)
                || envelope.size.is_some_and(|size| local_bytes > size);
            if !segment.sealed || !outside {
                return false;
            }
            if floor.is_none_or(|floor| segment.end_offset > floor) {
                return true;
            }
            local_bytes -= segment.size.as_bytes_u64();
        }
        false
    }

    /// Whether this replica is the one that deletes the partition's objects:
    /// the primary of a tiered partition that applied the view it started,
    /// as for [`Self::total_retention_end`].
    pub(crate) fn deletes_objects(&self) -> bool {
        let consensus = &self.consensus;
        self.is_tiered()
            && consensus.is_primary()
            && consensus.is_normal()
            && !consensus.is_transferring()
            && consensus.applied_view_start()
    }

    /// The delete state of the current view and configuration. What an
    /// earlier one left is dropped, and its job cancelled: a primary only
    /// acts on what it learned while it has been the primary without a
    /// break.
    fn object_deletes_of_this_view(&mut self) -> &mut ObjectDeletes {
        if !self.object_deletes_are_current() {
            self.object_deletes = ObjectDeletes {
                tenure: Some(DeleteTenure {
                    configuration_epoch: self.consensus.configuration_epoch(),
                    view: self.consensus.view(),
                    swept: false,
                }),
                ..ObjectDeletes::default()
            };
        }
        &mut self.object_deletes
    }

    /// Whether the delete state belongs to the current view and
    /// configuration.
    fn object_deletes_are_current(&self) -> bool {
        self.object_deletes.tenure.is_some_and(|tenure| {
            tenure.configuration_epoch == self.consensus.configuration_epoch()
                && tenure.view == self.consensus.view()
        })
    }

    /// Drop what this replica began against the object store as the primary
    /// of its view, and cancel those jobs, as a view change does. The job
    /// numbers keep counting, so a late result never matches a later job.
    pub(crate) fn drop_tier_work_of_view(&mut self) {
        self.object_deletes = ObjectDeletes::default();
        self.long_term_deletes.clear();
        self.manifest_publishes = None;
        *self.long_term_rewrites = LongTermRewrites::default();
        self.reset_topic_object_check(None);
        self.long_term_merges.clear();
        self.segment_verifies = None;
    }

    /// Queue the objects of the segment from `start_offset` to `end_offset`
    /// for their delete, when this replica is the one that deletes. Any
    /// other replica keeps nothing: the next primary finds the objects by
    /// listing them.
    pub(super) fn retire_segment_objects(
        &mut self,
        start_offset: u64,
        end_offset: u64,
        retired_at: IggyTimestamp,
    ) {
        if !self.deletes_objects() {
            return;
        }
        self.object_deletes_of_this_view()
            .retired
            .retire(start_offset, end_offset, retired_at);
    }

    /// The last offset a segment may hold for its objects to be deleted: the
    /// lowest of the committed truncation watermark, this replica's own trim
    /// point and the consumer barrier with the stores this primary staged.
    /// `None` while the watermark or the trim point is missing, or the
    /// barrier is not known.
    ///
    /// Each replica enforces the watermark against its own barrier, at a
    /// moment no partition commit orders, so a peer can keep a segment that
    /// this replica removed. The peer then reads that segment from these
    /// objects for as long as a committed offset needs it. A store that
    /// rewinds a consumer can commit, and a peer apply it, before its offset
    /// file is written here, so a staged store counts from its prepare on.
    pub(super) fn object_delete_bound(&self, committed_up_to: Option<u64>) -> Option<u64> {
        let bound = committed_up_to?.min(self.chain_trim_point()?);
        match self.staged_offset_barrier() {
            ConsumerBarrier::None => Some(bound),
            ConsumerBarrier::At(barrier) => Some(bound.min(barrier)),
            ConsumerBarrier::Unknown { .. } => None,
        }
    }

    pub(super) fn segment_start_offsets(&self) -> Vec<u64> {
        self.log
            .segments()
            .iter()
            .map(|segment| segment.start_offset)
            .collect()
    }

    /// Start the next object-store job of this partition's deletes, when
    /// this replica is the primary and none is in flight. The caller runs it
    /// under the returned scope and hands the result to
    /// [`Self::finish_object_delete`].
    ///
    /// The first job of a primary lists the incarnation's objects, since the
    /// segments an earlier primary queued are not known here, and reads
    /// where the ones that may be gone end. Every later
    /// job deletes the objects of the queued segments whose grace period
    /// ended by `now` and that end at or below `object_delete_bound` of
    /// `committed_up_to`, the truncation watermark metadata holds. A
    /// segment the listing kept is queued once that bound passes it, to wait
    /// its grace period from `now`. When nothing is due and a listing
    /// stopped reading above the bound, the job lists again and reads on
    /// from there, once nothing is kept or the bound reached that point. It
    /// also reads on from the lowest segment the full queue left out, once
    /// the queue is at most half full. After a delete that failed on a
    /// segment, and after `DELETES_PER_SWEEP_TURN` deletes in a row, that
    /// sweep goes first.
    ///
    /// A replica that is not the primary drops what it queued and cancels
    /// the job it started, so a pass over a demoted replica is what stops
    /// its job.
    ///
    /// A partition that places its batches has no objects of this kind. Its
    /// jobs are those of `Self::begin_long_term_delete`, which no
    /// watermark bounds.
    pub fn begin_object_delete(
        &mut self,
        now: IggyTimestamp,
        committed_up_to: Option<u64>,
    ) -> Option<(crate::ObjectDeleteJob, iggy_object_store::TierScopeToken)> {
        if self.keeps_long_term_log() {
            return self.begin_long_term_delete(now);
        }
        if !self.deletes_objects() {
            self.object_deletes = ObjectDeletes::default();
            return None;
        }
        let prefix = self.object_prefix()?;
        let keep_up_to = self.chain_trim_point()?;
        // Before the bound, whose consumer barrier reads every offset table.
        let current = self.object_deletes_of_this_view();
        if current.running.is_some() || !current.may_have_work() {
            return None;
        }
        let bound = self.object_delete_bound(committed_up_to)?;
        let deletes = &mut self.object_deletes;
        let sweep_from = if deletes.swept() {
            deletes.kept.release(bound, now, &mut deletes.retired);
            deletes
                .kept
                .resume_from(bound)
                .into_iter()
                .chain(deletes.retired.resweep_from())
                .min()
        } else {
            Some(0)
        };
        if sweep_from.is_none() && deletes.retired.is_empty() {
            return None;
        }
        let sweep_waits = deletes.sweep_goes_first() && sweep_from.is_some();
        let due: Box<[_]> = if deletes.swept() && !sweep_waits {
            self.due_retired_segments(now, bound).collect()
        } else {
            Box::default()
        };
        let (work, running) = if due.is_empty() {
            let from = sweep_from?;
            self.object_deletes.sweep_before_retry = false;
            self.object_deletes.deletes_since_sweep = 0;
            let left_out = self.object_deletes.retired.take_left_out(from);
            (
                crate::ObjectDeleteWork::Sweep {
                    segment_starts: self.segment_start_offsets(),
                    bound,
                    keep_up_to,
                    from,
                },
                RunningObjectDelete::Sweep {
                    committed_up_to,
                    left_out,
                },
            )
        } else {
            let start_offsets = due.iter().map(|(start_offset, _)| *start_offset).collect();
            let retired = &self.object_deletes.retired;
            let retry_etags = due
                .iter()
                .filter_map(|(start, _)| Some((*start, retired.retry_etag(*start)?.clone())))
                .collect();
            (
                crate::ObjectDeleteWork::Delete {
                    start_offsets,
                    retry_etags,
                    bound,
                },
                RunningObjectDelete::Delete { sent: due, bound },
            )
        };
        let scope = iggy_object_store::TierScope::new();
        let token = scope.token();
        self.object_delete_jobs += 1;
        let id = self.object_delete_jobs;
        self.object_deletes.running = Some(Box::new((id, running, scope)));
        Some((crate::ObjectDeleteJob { id, prefix, work }, token))
    }

    fn due_retired_segments(
        &self,
        now: IggyTimestamp,
        bound: u64,
    ) -> impl Iterator<Item = (u64, RetiredSegment)> {
        let segments = self.log.segments();
        let uploading = self.segment_upload.as_ref().map(|(_, _, start)| *start);
        self.object_deletes
            .retired
            .due(now, bound, move |start_offset| {
                uploading == Some(start_offset)
                    || segments
                        .binary_search_by_key(&start_offset, |segment| segment.start_offset)
                        .is_ok()
            })
    }

    /// Take the result of the job numbered `id`. A result of a job this
    /// partition does not wait for, or one that arrives after primacy moved,
    /// changes nothing.
    ///
    /// A sweep queues the segments that [`crate::SweptObjects::ended_by`]
    /// proves gone, each with the end its object records, to wait their
    /// grace period from `now`. It keeps the lowest of the others that it
    /// read up to this replica's trim point until the bound passes their
    /// recorded ends. A sweep that failed is repeated by a later pass. A
    /// delete forgets the segments it removed, and the ones it did not stay
    /// queued.
    ///
    /// A successful sweep, and a full successful turn of deletes, with more
    /// segments due request another pass at the same bound, behind the
    /// other partitions on the shard.
    pub fn finish_object_delete(
        &mut self,
        id: u64,
        outcome: crate::ObjectDeleteOutcome,
        now: IggyTimestamp,
    ) -> ObjectDeleteProgress {
        if self.keeps_long_term_log() {
            return ObjectDeleteProgress {
                long_term_deleted: self.finish_long_term_delete(id, outcome, now),
                ..Default::default()
            };
        }
        ObjectDeleteProgress {
            continue_through: self.finish_segment_object_delete(id, outcome, now),
            ..Default::default()
        }
    }

    fn finish_segment_object_delete(
        &mut self,
        id: u64,
        outcome: crate::ObjectDeleteOutcome,
        now: IggyTimestamp,
    ) -> Option<u64> {
        let awaited = self
            .object_deletes
            .running
            .as_ref()
            .is_some_and(|running| running.0 == id);
        if !awaited {
            return None;
        }
        if !self.deletes_objects() || !self.object_deletes_are_current() {
            self.object_deletes = ObjectDeletes::default();
            return None;
        }
        let (_, running, _scope) = *self.object_deletes.running.take()?;
        let namespace_raw = self.namespace().inner();
        match (running, outcome) {
            (
                RunningObjectDelete::Sweep {
                    committed_up_to, ..
                },
                Ok(crate::ObjectDeleteDone::Swept(Ok(swept))),
            ) => return self.settle_sweep(committed_up_to, &swept, now),
            (
                RunningObjectDelete::Sweep { left_out, .. },
                Ok(crate::ObjectDeleteDone::Swept(Err(error))),
            ) => {
                if let Some(left_out) = left_out {
                    self.object_deletes.retired.leave_out(left_out);
                }
                warn!(
                    target: "partitions::iggy_partition",
                    namespace_raw,
                    %error,
                    "sweeping the objects of the partition failed and is tried again"
                );
            }
            (
                RunningObjectDelete::Delete { sent, bound },
                Ok(crate::ObjectDeleteDone::Deleted { failed, wider }),
            ) => {
                let full_success = sent.len() == RETIRED_SEGMENTS_PER_TURN
                    && failed.is_empty()
                    && wider.is_empty();
                // Keep a wider log until both watermarks reach its actual end.
                for (start, end) in wider {
                    self.object_deletes.retired.observe_range(start, end, now);
                }
                let failures = failed.len();
                let deletes = &mut self.object_deletes;
                deletes.retired.settle(&sent, failed);
                deletes.sweep_before_retry = failures > 0;
                deletes.deletes_since_sweep = deletes.deletes_since_sweep.saturating_add(1);
                if failures > 0 {
                    warn!(
                        target: "partitions::iggy_partition",
                        namespace_raw,
                        failed = failures,
                        queued = self.object_deletes.retired.len(),
                        "some objects of removed segments were not deleted and are tried again"
                    );
                } else if full_success
                    && let Some(bound) = self.object_delete_bound(Some(bound))
                    && self.due_retired_segments(now, bound).next().is_some()
                {
                    return Some(bound);
                }
            }
            // A cancelled job, or a result of the other kind of work, settles
            // nothing: the queue is as the job found it, and a sweep that did
            // not finish runs again.
            (RunningObjectDelete::Sweep { left_out, .. }, _) => {
                if let Some(left_out) = left_out {
                    self.object_deletes.retired.leave_out(left_out);
                }
            }
            (RunningObjectDelete::Delete { .. }, _) => {}
        }
        None
    }

    /// Queue what a sweep that came with `committed_up_to` proved gone and
    /// keep what it read above the bound. Returns the bound when more
    /// segments are due, for the next pass to go on with.
    fn settle_sweep(
        &mut self,
        committed_up_to: Option<u64>,
        swept: &crate::SweptObjects,
        now: IggyTimestamp,
    ) -> Option<u64> {
        // The watermark the pass came with only trails the one metadata
        // holds now, so it never proves more than is true.
        let segment_starts = self.segment_start_offsets();
        let bound = self.object_delete_bound(committed_up_to);
        let found = bound.map_or_default(|bound| swept.ended_by(&segment_starts, bound));
        // A log that another replica sealed later can end past the trim
        // point, over segments this replica still holds. It is kept until
        // the bound passes its end, as the rest above the bound is.
        let kept: Vec<(u64, u64)> = self.chain_trim_point().map_or_else(Vec::new, |trim_point| {
            let queued: BTreeSet<u64> = found.iter().map(|(start, _)| *start).collect();
            swept
                .read_by(&segment_starts, trim_point)
                .into_iter()
                .filter(|(start, _)| !queued.contains(start))
                .collect()
        });
        let deletes = &mut self.object_deletes;
        let kept_count = kept.len();
        deletes.kept.keep(kept, swept.unread_from);
        for (start_offset, end_offset) in &found {
            deletes
                .retired
                .observe_range(*start_offset, *end_offset, now);
        }
        if let Some(tenure) = &mut deletes.tenure {
            tenure.swept = true;
        }
        debug!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            listed = swept.listed.len(),
            queued = found.len(),
            kept = kept_count,
            unread_from = ?swept.unread_from,
            "listed the objects of the partition for the segments that are gone"
        );
        // A sweep that took a turn in a run of deletes hands the run back,
        // as a full turn of deletes does.
        bound.filter(|bound| self.due_retired_segments(now, *bound).next().is_some())
    }

    /// Cancel the delete in flight when the consumer offset that `offset`
    /// reads, one that applied or that the primary staged, lies below the
    /// bound the job deletes up to. Its segments stay queued, and a later
    /// pass takes up those the bound passes then. `offset` is read only
    /// while a delete runs.
    ///
    /// The bound and not the queued ends decide: the job deletes a `.log`
    /// object whose recorded end reaches up to the bound, and a log stored
    /// by another replica can end past the local segment it was queued as.
    pub(super) fn stop_object_deletes_needed_after(&self, offset: impl FnOnce() -> Option<u64>) {
        if let Some(running) = &self.object_deletes.running
            && let RunningObjectDelete::Delete { bound, .. } = &running.1
            && offset().is_some_and(|offset| *bound > offset)
        {
            // The job sends no request after this, but one it already sent
            // still lands.
            running.2.cancel();
        }
    }

    /// Account for a finished upload of the segment in `record`, and return
    /// the advance that tells every replica the store holds it.
    ///
    /// `None` when `floor_advance_over` builds none: an older segment above
    /// the floor still owes its advance, the record waits to take a larger
    /// largest timestamp from the store, or the advance would reach over
    /// offsets that this replica removed and nothing committed as deleted.
    /// The segment counts as uploaded either way, and
    /// [`Self::pending_floor_advance`] offers its advance once it can be sent.
    pub fn note_segment_uploaded(
        &mut self,
        record: &crate::segment_chain::SegmentRecord,
    ) -> Option<crate::tiered_floor::AdvanceTieredFloor> {
        let oldest = self.oldest_unuploaded_segment();
        let slot = self
            .log
            .segments()
            .binary_search_by_key(&record.start_offset, |segment| segment.start_offset)
            .ok()
            .filter(|slot| self.log.segments()[*slot].location == SegmentLocation::Local);
        if let Some(slot) = slot {
            self.log.segments_mut()[slot].location = SegmentLocation::Uploaded;
            // A segment stored out of turn leaves an older one local, which
            // the cursor must not step over.
            if oldest == Some(slot) {
                self.upload_cursor = record.end_offset.checked_add(1).and_then(NonZeroU64::new);
            }
        }
        self.floor_advance_over(record)
    }

    /// The advance of an upload that finished and whose segment the floor has
    /// not passed: its request was refused or lost, or has not committed yet.
    ///
    /// Only the oldest segment above the floor can owe one, since an advance
    /// starts right after the floor. `None` while that segment is still
    /// local, so no advance reaches over a segment the store does not hold,
    /// and while offsets this replica removed are not committed as deleted.
    /// `None` too until this replica is the primary and applied every
    /// command committed before its view started, as the floor is stale
    /// until then.
    #[must_use]
    pub fn pending_floor_advance(&self) -> Option<crate::tiered_floor::AdvanceTieredFloor> {
        if !self.state_machines_current() {
            return None;
        }
        let segment = self.oldest_sealed_segment_above_floor()?;
        if segment.location != SegmentLocation::Uploaded {
            return None;
        }
        let record = self.undisputed_segment_record(segment)?;
        self.floor_advance_over(&record)
    }

    /// The oldest sealed segment above the tiered floor that holds messages:
    /// the only one the next advance may confirm.
    fn oldest_sealed_segment_above_floor(&self) -> Option<&Segment> {
        self.log.segments()[self.first_slot_above_floor()..]
            .iter()
            .find(|segment| segment.sealed && segment.size.as_bytes_u64() > 0)
    }

    /// The chain's record of the sealed `segment`, unless an advance
    /// contradicted it or it is outdated and waits for its hash from disk.
    fn undisputed_segment_record(
        &self,
        segment: &Segment,
    ) -> Option<crate::segment_chain::SegmentRecord> {
        let chain = self.segment_chain.as_ref()?;
        self.sealed_segment_record(segment.start_offset)
            .filter(|record| {
                // An advance that ends anywhere inside the segment and does
                // not match it means the store holds other bytes there.
                !chain.outdated(record, segment)
                    && chain
                        .diverged()
                        .range(record.start_offset..=record.end_offset)
                        .next()
                        .is_none()
            })
    }

    /// The advance that tells every replica the store holds the segment in
    /// `record`. It starts right after the floor, which the floor machine
    /// requires, so it also covers every offset between the floor and the
    /// segment.
    ///
    /// `None` unless `record` is the oldest sealed segment above the floor
    /// that holds messages. The advance carries the hash of that one segment,
    /// so one that also covered an earlier segment would leave it unconfirmed.
    /// `None` too while the chain waits to record a larger largest timestamp
    /// that the store holds the segment with: once the advance applies, every
    /// replica may evict the segment and keep only its record.
    ///
    /// The offsets it covers below the segment hold no message on this
    /// replica. The store holds none below this replica's first
    /// segment, and only a committed truncation says no other replica holds
    /// them either: each replica expired its own segments before the topic
    /// was tiered. `None` while one of those is above the committed
    /// truncation watermark.
    ///
    /// Below a first segment that starts after a gap, the log held no
    /// offset, but retention can have removed the segments before the gap,
    /// and the chain records the gap's last offset as the trim point only
    /// once an append of it succeeds. So the last offset removed is the
    /// one before the segment unless the trim point is above it.
    fn floor_advance_over(
        &self,
        record: &crate::segment_chain::SegmentRecord,
    ) -> Option<crate::tiered_floor::AdvanceTieredFloor> {
        if self
            .oldest_sealed_segment_above_floor()
            .is_none_or(|segment| segment.start_offset != record.start_offset)
            || self
                .segment_chain
                .as_ref()
                .is_some_and(|chain| chain.awaits_raise(record.start_offset))
        {
            return None;
        }
        let next = self
            .tiered_floor()
            .map_or(0, |floor| floor.saturating_add(1));
        let front = self.log.segments().first()?;
        let before_front = self.front_trim_point();
        let last_removed = if front.starts_after_gap {
            self.chain_trim_point().max(before_front)
        } else {
            before_front
        };
        if let Some(last_removed) = last_removed
            && last_removed >= next
            && Some(last_removed) > self.committed_truncation
        {
            return None;
        }
        Some(crate::tiered_floor::AdvanceTieredFloor {
            start: next.min(record.start_offset),
            up_to: record.end_offset,
            hash: record.hash,
        })
    }

    /// Drop the leading advances that the chain holds or a segment settled,
    /// so that choosing the next job looks at one advance however many wait.
    pub(super) fn drop_recorded_advances(&mut self) {
        let Some(chain) = self.segment_chain.as_ref() else {
            return;
        };
        while self
            .pending_advances
            .front()
            .is_some_and(|advance| !chain.lacks_advance(advance))
        {
            let _: Option<crate::tiered_floor::AdvanceTieredFloor> =
                self.pending_advances.pop_front();
        }
    }

    /// A checkpoint keeps the floor and lets the WAL drop the advances that
    /// moved it. One taken before the chain holds them leaves a restarted
    /// replica to find their segments in the store, see
    /// [`Self::begin_floor_repair`], before it evicts them or any segment
    /// after them. It waits only while the I/O lane is about to record them.
    ///
    /// A failed append is retried after a delay that keeps growing, and only
    /// checkpoints bound the WAL, so a checkpoint does not wait for a retry.
    /// Nor does it wait where the lane never reaches the tiering step.
    pub(super) fn checkpoint_waits_for_advances(&self) -> bool {
        self.has_io_dispatcher()
            && !self.materialization_missing
            && self
                .maintenance
                .tiering
                .as_ref()
                .is_some_and(|pending| pending.failures == 0)
            && !self.pending_advances.is_empty()
    }

    /// Whether the last step toward a complete chain failed, and the I/O lane
    /// waits to run it again.
    pub(crate) fn tiering_retry_pending(&self) -> bool {
        self.maintenance
            .tiering
            .as_ref()
            .is_some_and(|pending| pending.failures > 0)
    }

    /// Take a floor advance this replica applied. The store holds the
    /// segment, so this replica may evict its own copy, but only once it has
    /// recorded the advance and its own sealed record carries the same hash.
    ///
    /// The next upload of a primary waits for this advance, so it asks for a
    /// pass rather than leave that upload to the timer.
    pub(crate) fn note_tiered_advance(&mut self, advance: crate::tiered_floor::AdvanceTieredFloor) {
        self.want_upload();
        self.pending_advances.push_back(advance);
        if let Some(prefix) = self.object_prefix() {
            self.request_tiering(prefix);
        }
        self.notify_io();
    }

    /// Act on what the chain learned from a new record: report the advances
    /// that this replica's segments contradict, and stage the eviction of the
    /// segments an advance confirmed.
    pub(super) fn chain_settled(&mut self, diverged: &[u64]) {
        self.report_divergences(diverged);
        self.stage_eviction(IggyTimestamp::now());
    }

    /// Report the advances, by the last offset they cover, that this
    /// replica's segments contradict.
    pub(crate) fn report_divergences(&self, diverged: &[u64]) {
        for up_to in diverged {
            error!(
                target: "partitions::iggy_partition",
                namespace_raw = self.namespace().inner(),
                up_to,
                "a tiered floor advance does not match this replica's segment, which stays on disk"
            );
        }
    }

    /// The last offsets of the floor advances that this replica's own
    /// segments contradict. Any entry means the replica and the store
    /// disagree about committed bytes.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn tiered_divergences(&self) -> Vec<u64> {
        self.segment_chain
            .as_ref()
            .map_or_default(|chain| chain.diverged().keys().copied().collect())
    }

    /// Keep what the topic says stays on local disk, for the evictions that a
    /// floor advance stages between two passes of the segment cleaner.
    pub fn set_local_envelope(&mut self, envelope: Option<LocalEnvelope>) {
        if self.local_envelope != envelope {
            self.local_envelope = envelope;
            self.stop_eviction();
        }
    }

    /// Hand the I/O lane the segments that may leave the disk now: sealed,
    /// below the tiered floor, confirmed by an advance and outside the local
    /// envelope.
    pub fn stage_eviction(&mut self, now: IggyTimestamp) {
        let (Some(envelope), Some(floor)) = (self.local_envelope, self.tiered_floor()) else {
            return;
        };
        if self.queue_eviction(now, floor, envelope).is_some() {
            self.notify_io();
        }
    }

    pub(super) fn stop_eviction(&mut self) {
        if self.maintenance.eviction.is_some() {
            self.maintenance.eviction = None;
            self.maintenance.release_if_idle();
        }
        self.eviction_check = None;
    }

    pub(super) fn eviction_needs_turn(&self) -> bool {
        self.maintenance.eviction.is_some()
            && self.maintenance.removing.is_none()
            && self
                .eviction_check
                .as_deref()
                .is_none_or(|check| check.answer.get().is_some())
    }

    /// Whether the tiering job that is ready lets other work go first. It
    /// does so once after every job, so a long hash does not hold up commits.
    pub(super) fn tiering_yields(&mut self) -> bool {
        self.maintenance
            .tiering
            .as_mut()
            .is_some_and(|pending| std::mem::take(&mut pending.yielding))
    }

    /// Bytes the next step toward a complete chain reads into one buffer,
    /// `None` when the chain is complete. Moves the scan to the sealed
    /// segment the step hashes.
    pub(super) fn next_tiering_read_len(&mut self) -> Option<usize> {
        let recordable_trim_point = self.recordable_trim_point();
        let pending = self.maintenance.tiering.as_mut()?;
        let Some(chain) = self.segment_chain.as_ref() else {
            let _: &String = self.partition_dir.as_ref()?;
            return Some(0);
        };
        let segments = self.log.segments();
        let _: &Segment = segments.first()?;
        if let Some(removed) = recordable_trim_point
            && chain.trim(removed).is_some()
        {
            return Some(0);
        }
        if self
            .pending_advances
            .front()
            .is_some_and(|advance| chain.lacks_advance(advance))
            || chain.pending_raise().is_some()
        {
            return Some(0);
        }
        let scanned = segments.partition_point(|segment| segment.start_offset < pending.scan_from);
        let segment = segments[scanned..]
            .iter()
            .zip(&self.log.storages()[scanned..])
            .find_map(|(segment, storage)| {
                (segment.sealed
                    && segment.size.as_bytes_u64() > 0
                    && chain.lacks_record(segment)
                    && storage.segment_and_index_paths().0.is_some())
                .then_some(segment)
            })?;
        pending.scan_from = segment.start_offset;
        let size = segment.size.as_bytes_u64();
        if !pending
            .digest
            .as_ref()
            .is_some_and(|digest| digest.resumes(segment.start_offset, size))
        {
            pending.digest = Some(Box::new(crate::segment_chain::SegmentDigest::from_disk(
                segment.start_offset,
            )));
        }
        pending.digest.as_ref().map(|digest| digest.step_len(size))
    }

    /// The next step toward a complete chain, `None` when it is complete.
    pub(super) fn next_tiering_job(&mut self) -> Option<crate::segment_chain::TieringJob> {
        if !self.tiering_can_run() {
            return None;
        }
        let _: usize = self.next_tiering_read_len()?;
        let pending = self.maintenance.tiering.as_ref()?;
        let Some(chain) = self.segment_chain.as_ref() else {
            return Some(crate::segment_chain::TieringJob::Open {
                directory: self.partition_dir.clone()?,
                prefix: pending.prefix,
                trim_point: self.recordable_trim_point(),
            });
        };
        let segments = self.log.segments();
        if let Some(removed) = self.recordable_trim_point()
            && let Some(append) = chain.trim(removed)
        {
            return Some(crate::segment_chain::TieringJob::Append(append));
        }
        // Advances apply in offset order, and the recorded ones were dropped
        // from the front.
        if let Some(append) = self
            .pending_advances
            .front()
            .and_then(|advance| chain.record_advance(advance))
        {
            return Some(crate::segment_chain::TieringJob::Append(append));
        }
        if let Some(append) = chain.pending_raise() {
            return Some(crate::segment_chain::TieringJob::Append(append));
        }
        let digest = pending.digest.clone()?;
        let index = segments
            .binary_search_by_key(&pending.scan_from, |segment| segment.start_offset)
            .ok()?;
        Some(crate::segment_chain::TieringJob::Hash {
            log_path: self.log.storages()[index].segment_and_index_paths().0?,
            append: chain.hash_from_disk(&segments[index], self.created_revision())?,
            digest,
        })
    }

    /// Give the local segment of `record` the largest timestamp the record
    /// holds when it is larger, as one the floor repair took from the store.
    fn take_recorded_max_timestamp(&mut self, record: &crate::segment_chain::SegmentRecord) {
        let segments = self.log.segments_mut();
        if let Ok(index) =
            segments.binary_search_by_key(&record.start_offset, |segment| segment.start_offset)
        {
            let segment = &mut segments[index];
            if segment.end_offset == record.end_offset {
                segment.max_timestamp = segment.max_timestamp.max(record.max_timestamp);
            }
        }
    }

    /// The trim point of the first segment: the last offset retention
    /// removed before it, `None` for a front at zero.
    pub(crate) fn front_trim_point(&self) -> Option<u64> {
        self.log.segments().first()?.start_offset.checked_sub(1)
    }

    /// The trim point of the first segment that the chain may record, `None`
    /// while [`Self::withheld_trim_point`] holds it back.
    pub(crate) fn recordable_trim_point(&self) -> Option<u64> {
        self.front_trim_point().filter(|removed| {
            self.withheld_trim_point()
                .is_none_or(|withheld| *removed > withheld)
        })
    }

    /// A step that fails leaves the chain as it was and runs again after a
    /// delay that grows with every failure in a row.
    pub(super) fn accept_tiering(
        &mut self,
        result: crate::PartitionIoResult,
    ) -> Result<(), IggyError> {
        let crate::PartitionIoResult::Tiering(result) = result else {
            return Err(IggyError::CannotWriteToFile);
        };
        let failure = match result {
            crate::segment_chain::TieringResult::Opened(Ok(chain)) => {
                self.adopt_segment_chain(&chain).err()
            }
            crate::segment_chain::TieringResult::Opened(Err(error)) => Some(error),
            crate::segment_chain::TieringResult::Appended(Ok(record)) => {
                let diverged = self
                    .segment_chain
                    .as_mut()
                    .map(|chain| chain.note_appended(&record));
                // A segment that sealed without a record is uploadable only
                // from here on.
                if let crate::segment_chain::ChainRecord::Sealed(sealed) = &record {
                    self.take_recorded_max_timestamp(sealed);
                    self.want_upload();
                }
                self.chain_settled(&diverged.unwrap_or_default());
                None
            }
            crate::segment_chain::TieringResult::Appended(Err(error)) => Some(error.into()),
            crate::segment_chain::TieringResult::Hashed(digest) => {
                if let Some(pending) = &mut self.maintenance.tiering
                    && pending
                        .digest
                        .as_ref()
                        .is_some_and(|captured| digest.continues(captured))
                {
                    pending.digest = Some(digest);
                }
                None
            }
        };
        let Some(failure) = failure else {
            if let Some(pending) = &mut self.maintenance.tiering {
                pending.failures = 0;
                pending.yielding = true;
            }
            return Ok(());
        };
        let transient = matches!(failure, crate::segment_chain::ChainError::Io(_));
        let now = self.consensus.clock_realtime_micros();
        let retry_in_micros =
            self.maintenance
                .tiering
                .as_mut()
                .filter(|_| transient)
                .map(|pending| {
                    let backoff = TIERING_RETRY_BACKOFF_BASE_MICROS
                        << pending.failures.min(TIERING_RETRY_BACKOFF_MAX_SHIFT);
                    pending.failures = pending.failures.saturating_add(1);
                    pending.retry_after_micros = now.saturating_add(backoff);
                    backoff
                });
        if retry_in_micros.is_none() {
            self.maintenance.tiering = None;
        }
        error!(
            target: "partitions::iggy_partition",
            namespace_raw = self.namespace().inner(),
            %failure,
            retry_in_micros,
            "cannot complete the partition's segment chain"
        );
        Ok(())
    }

    pub(super) fn eviction_is_ready(&mut self, through: u64) -> bool {
        if self.is_shutting_down() {
            self.stop_eviction();
            return false;
        }
        // Until retention durably unlinks the old front, evicting its successor
        // can leave a local log before the remote prefix on restart.
        if self.maintenance.removing.is_some() {
            return false;
        }
        let segments = self.log.segments();
        let slot = self.first_local_slot();
        let next = segments
            .get(slot)
            .filter(|_| slot + 1 < segments.len())
            .filter(|segment| {
                segment.sealed
                    && segment.end_offset <= through
                    && self.segment_chain.as_ref().is_some_and(|chain| {
                        chain.evictable(segment.start_offset, segment.end_offset)
                    })
            });
        let Some(segment) = next else {
            self.stop_eviction();
            return false;
        };
        let (start_offset, end_offset) = (segment.start_offset, segment.end_offset);
        if self.persistence_checkpoint_pending() {
            return false;
        }
        // The WAL links its tail and checkpoint-cursor segments and boot reads
        // the latter, so evicting either would wedge every replica's boot.
        if let Some(persistence) = &self.persistence
            && let Some(checkpoint) = persistence.segment_checkpoint()
            && (start_offset >= checkpoint.start_offset || end_offset >= checkpoint.next_offset)
        {
            persistence.request_checkpoint();
            return false;
        }
        true
    }

    /// The slot of the first segment still on local disk. Remote segments are
    /// always the front of the list, so a binary search finds where they end
    /// without walking a prefix that grows with every eviction.
    fn first_local_slot(&self) -> usize {
        self.log
            .segments()
            .partition_point(|segment| segment.location == SegmentLocation::Remote)
    }

    fn eviction_target(&self) -> Option<(ObjectPrefix, SegmentRecord, &Rc<RemoteSegments>)> {
        let start = self
            .log
            .segments()
            .get(self.first_local_slot())?
            .start_offset;
        Some((
            self.object_prefix()?,
            self.sealed_segment_record(start)?,
            self.remote_segments()?,
        ))
    }

    fn eviction_log_path(&self) -> Option<String> {
        self.log
            .storages()
            .get(self.first_local_slot())?
            .messages_reader
            .as_ref()
            .map(|reader| reader.path())
    }

    fn current_eviction_check(&self) -> Option<&EvictionCheck> {
        let check = self.eviction_check.as_deref()?;
        let (prefix, record, store) = self.eviction_target()?;
        (check.prefix == prefix
            && check.record == record
            && check.history == self.poll_history
            && Rc::ptr_eq(&check.store, store))
        .then_some(check)
    }

    /// Confirm the copy outside the file lane. An advance can outlive the
    /// object, including when a transfer sends bytes because the store lost it.
    pub(super) fn drive_eviction_check(&mut self) -> bool {
        let Some(through) = self.maintenance.eviction else {
            return false;
        };
        if !self.eviction_is_ready(through) {
            return false;
        }
        if let Some(check) = self.current_eviction_check() {
            match check.answer.get() {
                None => return false,
                Some(Ok(verified_at)) if check.fresh(verified_at) => return true,
                Some(Ok(_)) => {} // File-lane admission waited too long; check again.
                Some(Err(())) => {
                    self.stop_eviction();
                    return false;
                }
            }
        }

        let Some((prefix, record, store)) = self.eviction_target() else {
            self.stop_eviction();
            return false;
        };
        let path = self.eviction_log_path();
        let storage = self.storage();
        let history = self.poll_history;
        let store = Rc::clone(store);
        let scope = TierScope::new();
        let token = scope.token();
        let answer = Rc::new(Cell::new(None));
        let report = Rc::clone(&answer);
        let read = Rc::clone(&store);
        let wake = self.io_wake();
        self.eviction_check = Some(Box::new(EvictionCheck {
            prefix,
            record,
            history,
            store,
            answer,
            _scope: scope,
        }));
        self.consensus().message_bus().spawn(async move {
            if let Ok(confirmed) = token
                .run_until_cancelled(read.confirms_eviction(
                    prefix,
                    &record,
                    path.as_deref().map(|path| (path, &storage)),
                ))
                .await
            {
                report.set(Some(confirmed.then(|| read.runtime().now()).ok_or(())));
                wake();
            }
        });
        false
    }

    pub(super) fn capture_segment_eviction(&mut self) -> Option<crate::PartitionIoJob<SB>> {
        let through = self.maintenance.eviction?;
        if !self.eviction_is_ready(through) {
            return None;
        }
        let check = self.current_eviction_check()?;
        if !check
            .answer
            .get()
            .is_some_and(|answer| answer.is_ok_and(|verified_at| check.fresh(verified_at)))
        {
            return None;
        }
        self.eviction_check = None;
        self.segment_eviction_job()
    }

    #[cfg(any(test, feature = "simulator"))]
    pub(super) async fn confirm_isolated_eviction(&self) -> bool {
        let Some((prefix, record, store)) = self.eviction_target() else {
            return false;
        };
        let path = self.eviction_log_path();
        let storage = self.storage();
        store
            .confirms_eviction(
                prefix,
                &record,
                path.as_deref().map(|path| (path, &storage)),
            )
            .await
    }

    pub(super) fn segment_eviction_job(&self) -> Option<crate::PartitionIoJob<SB>> {
        let slot = self.first_local_slot();
        let start_offset = self.log.segments().get(slot)?.start_offset;
        let messages_path = self.log.storages()[slot].segment_and_index_paths().0;
        let job = self
            .segment_chain
            .as_ref()?
            .evict(start_offset, messages_path)?;
        self.clear_state_transfer_offer_cache();
        Some(crate::PartitionIoJob::EvictSegment(Box::new(job)))
    }

    /// Mark the evicted segment `Remote` and drop what still names its `.log`,
    /// as retention does after an unlink. Returns whether the segment left the
    /// disk.
    ///
    /// A record or an unlink that may not be durable fails like any other
    /// durability failure. A failed unlink ends the pass; the next pass
    /// checks the object again before retrying.
    pub(super) fn accept_segment_eviction(
        &mut self,
        result: crate::PartitionIoResult,
    ) -> Result<bool, IggyError> {
        let crate::PartitionIoResult::SegmentEvicted(evicted) = result else {
            return Err(IggyError::CannotDeleteFile);
        };
        let start_offset = evicted.start_offset;
        if evicted.appended
            && let Some(chain) = self.segment_chain.as_mut()
        {
            chain.note_evicted(start_offset);
        }
        match evicted.outcome {
            Ok(()) => {}
            Err(crate::segment_chain::EvictionFailure::Unlink) => {
                self.stop_eviction();
                return Ok(false);
            }
            Err(crate::segment_chain::EvictionFailure::Record) => {
                return Err(IggyError::CannotWriteToFile);
            }
            Err(crate::segment_chain::EvictionFailure::Sync) => {
                return Err(IggyError::CannotSyncFile);
            }
        }
        let slot = self
            .log
            .segments()
            .binary_search_by_key(&start_offset, |segment| segment.start_offset)
            .map_err(|_| IggyError::CannotDeleteFile)?;
        self.log.segments_mut()[slot].location = SegmentLocation::Remote;
        self.log.storages_mut()[slot].messages_reader = None;
        self.log.reset_read_state(slot);
        self.log.journal().inner.forget_segment(start_offset);
        let _: Option<crate::state_transfer::SegmentChecksumMemo> = self
            .segment_checksum_cache
            .borrow_mut()
            .remove(&start_offset);
        self.clear_state_transfer_offer_cache();
        Ok(true)
    }

    pub(crate) async fn install_empty_segment(
        &mut self,
        config: &PartitionsConfig,
        start_offset: u64,
    ) -> Result<(), IggyError> {
        let job = self.prepare_empty_segment(config, start_offset);
        let segment = job
            .execute_with_storage(&self.storage(), self.consensus.message_bus())
            .await?;
        self.accept_empty_segment(segment);
        Ok(())
    }

    pub(crate) fn prepare_empty_segment(
        &self,
        config: &PartitionsConfig,
        start_offset: u64,
    ) -> crate::io::SegmentIoJob {
        let namespace = self.namespace();
        let (messages_path, index_path) = self.partition_dir().map_or_else(
            || {
                (
                    config.get_messages_path(
                        namespace.stream_id(),
                        namespace.topic_id(),
                        namespace.partition_id(),
                        start_offset,
                    ),
                    config.get_index_path(
                        namespace.stream_id(),
                        namespace.topic_id(),
                        namespace.partition_id(),
                        start_offset,
                    ),
                )
            },
            |directory| {
                (
                    format!("{directory}/{start_offset:0>20}.log"),
                    format!("{directory}/{start_offset:0>20}.index"),
                )
            },
        );
        crate::io::SegmentIoJob {
            messages_path,
            index_path,
            start_offset,
            segment_size: self.effective_segment_size(),
            persisted: self.durability().is_persisted(),
            preallocate: self.effective_preallocate_segments(config),
            segment_bodies: self.uses_segment_bodies(),
            old_index: None,
            chain_append: None,
            deferred: None,
        }
    }

    pub(crate) fn accept_empty_segment(&mut self, installed: crate::io::InstalledSegment) {
        self.segment_names_dirty.set(true);
        self.log.add_persisted_segment(
            installed.segment,
            installed.storage,
            installed.messages_writer,
            installed.index_writer,
        );
    }
}

/// Whether `segment` is sealed and nothing has stored it yet.
fn waits_for_upload(segment: &Segment) -> bool {
    segment.sealed && segment.location == SegmentLocation::Local && segment.size.as_bytes_u64() > 0
}
