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

//! The HEADs of a verify job, see [`crate::segment_verify`], and the
//! partition's side of a pass: which replica runs it, and what it logs.
//! The floor repair, see [`IggyPartition::begin_floor_repair`], runs its
//! HEADs in the same jobs.

use std::collections::BTreeMap;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    KeyLayout, ObjectPrefix, ObjectStore, ObjectStoreError, SegmentKey, SegmentMetadata,
    SegmentObject, TierExecutor, TierJobClass, TierJobRequest, TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use tracing::{debug, error, info, warn};

use crate::IggyPartition;
use crate::segment_chain::SegmentRecord;
use crate::segment_verify::{
    Finding, ObjectHead, SEGMENT_VERIFY_BATCH_MAX, SegmentHeads, SegmentVerifies, SegmentVerifyJob,
    SegmentVerifyOutcome, SegmentVerifyReport, Transition, Unanswered, VerifyBegin, VerifyTally,
    index_divergence, log_divergence, log_metadata_differs,
};
use crate::tiered_floor::AdvanceTieredFloor;

/// Runs the jobs of a shard's verify passes, behind a pointer, so the shard
/// does not carry the executor's type.
pub trait SegmentVerifier {
    /// HEAD the objects of `job` under `scope`. The job stops when the scope
    /// is cancelled, as when its partition loses primacy.
    fn verify(
        &self,
        job: SegmentVerifyJob,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, SegmentVerifyOutcome>;
}

/// Verifies through a tier executor, in its housekeeping class, which yields
/// to fetches and uploads. The job never goes through the read cache.
pub struct ExecutorSegmentVerifier<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorSegmentVerifier<E> {
    /// A verifier that runs its jobs on `executor`, under the object keys of
    /// `layout`.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
    }

    /// The executor the jobs go through.
    #[must_use]
    pub const fn executor(&self) -> &E {
        &self.executor
    }
}

impl<E: TierExecutor> SegmentVerifier for ExecutorSegmentVerifier<E> {
    fn verify(
        &self,
        job: SegmentVerifyJob,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, SegmentVerifyOutcome> {
        let layout = self.layout.clone();
        let request = TierJobRequest::new(TierJobClass::Housekeeping, scope);
        self.executor
            .submit(request, move |store| async move {
                head_segments(&*store, &layout, &job).await
            })
            .boxed_local()
    }
}

/// HEAD the `.log` and then the `.index` of each segment of `job`, in order.
///
/// The HEADs stop at the first one that the store answers with an error
/// other than [`ObjectStoreError::NotFound`]. The `.index` of a segment
/// whose `.log` is missing is not asked for. A `.log` that differs from the
/// record is reported even when the HEAD of its `.index` fails.
pub async fn head_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    job: &SegmentVerifyJob,
) -> SegmentVerifyReport {
    let mut report = SegmentVerifyReport {
        answered: Vec::with_capacity(job.segments.len()),
        unanswered: None,
    };
    for record in &job.segments {
        let start_offset = record.start_offset;
        let unanswered = |error| {
            Some(Unanswered {
                start_offset,
                error,
            })
        };
        let log = match head(store, layout, job.prefix, start_offset, SegmentObject::Log).await {
            Ok(log) => log,
            Err(error) => {
                report.unanswered = unanswered(error);
                break;
            }
        };
        let index = match &log {
            ObjectHead::NotFound => None,
            ObjectHead::Found(held) => {
                match head(
                    store,
                    layout,
                    job.prefix,
                    start_offset,
                    SegmentObject::Index,
                )
                .await
                {
                    Ok(index) => Some(index),
                    Err(error) => {
                        if log_divergence(held, record).is_some() {
                            report.answered.push(SegmentHeads {
                                record: *record,
                                log,
                                index: None,
                            });
                        }
                        report.unanswered = unanswered(error);
                        break;
                    }
                }
            }
        };
        report.answered.push(SegmentHeads {
            record: *record,
            log,
            index,
        });
    }
    report
}

async fn head<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: ObjectPrefix,
    start_offset: u64,
    object: SegmentObject,
) -> Result<ObjectHead, ObjectStoreError> {
    let key = layout.segment_key(&SegmentKey {
        prefix,
        start_offset,
        object,
    });
    match store.head(&key).await {
        Ok(meta) => Ok(ObjectHead::Found(meta)),
        Err(ObjectStoreError::NotFound { .. }) => Ok(ObjectHead::NotFound),
        Err(error) => Err(error),
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this replica verifies the segments its partition stored: the
    /// settled primary of a tiered partition whose segments are its own, one
    /// that neither places its batches nor follows another cluster's log.
    pub(crate) fn verifies_segments(&self) -> bool {
        self.deletes_objects() && !self.keeps_long_term_log() && self.peer_log.is_none()
    }

    /// How many stored segments the passes of this view found with an object
    /// missing, and how many with one that differs. Zero on a replica that
    /// does not verify.
    #[must_use]
    pub fn stored_segment_findings(&self) -> (usize, usize) {
        self.segment_verifies
            .as_deref()
            .filter(|state| self.verifies_segments() && state.view() == self.consensus().view())
            .map_or((0, 0), |state| (state.missing(), state.diverged()))
    }

    /// Whether [`Self::begin_segment_verify`] at `now`, under the verifier
    /// `grant`, would do more than return [`VerifyBegin::Idle`].
    #[must_use]
    pub fn segment_verify_due(&self, now: IggyTimestamp, grant: u64) -> bool {
        self.verifies_segments()
            && self.segment_chain.is_some()
            && self.object_prefix().is_some()
            && self
                .segment_verifies
                .as_deref()
                .filter(|state| state.view() == self.consensus().view() && state.grant() == grant)
                .is_none_or(|state| state.wants_job(now))
    }

    /// Start the next job of the verify pass, or a pass when one is due at
    /// `now`. The first pass of a view, and the first under the shard's
    /// verifier `grant`, is due at once: what a revoked verifier found
    /// counts for nothing. The caller runs the job under its scope and hands
    /// the result to [`Self::finish_segment_verify`] with its number.
    ///
    /// A replica that does not verify drops what it found, which cancels its
    /// job.
    pub fn begin_segment_verify(&mut self, now: IggyTimestamp, grant: u64) -> VerifyBegin {
        if !self.verifies_segments() {
            self.segment_verifies = None;
            return VerifyBegin::Idle;
        }
        let Some(prefix) = self.object_prefix() else {
            return VerifyBegin::Idle;
        };
        let view = self.consensus().view();
        let namespace_raw = self.namespace().inner();
        let trim_point = self.chain_trim_point();
        let Some(chain) = self.segment_chain.as_deref() else {
            return VerifyBegin::Idle;
        };
        let state = match &mut self.segment_verifies {
            Some(state) if state.view() == view && state.grant() == grant => state,
            slot => slot.insert(Box::new(SegmentVerifies::new(view, grant))),
        };
        let dropped = trim_point.map_or(0, |trim_point| state.trim(trim_point));
        if dropped > 0 {
            debug!(
                namespace_raw,
                dropped, "dropped the findings of segments the partition no longer stores"
            );
        }
        let id = self.segment_verify_jobs + 1;
        let begin = state.begin(now, id, prefix, chain.last_confirmed(), |cursor| {
            chain.confirmed_from(cursor)
        });
        if matches!(begin, VerifyBegin::Job { .. }) {
            self.segment_verify_jobs = id;
        }
        begin
    }

    /// Take the result of the verify job numbered `id`, and log each finding
    /// it made or cleared. Returns what it counts for, `None` for a result
    /// this replica does not wait for.
    pub fn finish_segment_verify(
        &mut self,
        id: u64,
        outcome: &SegmentVerifyOutcome,
    ) -> Option<VerifyTally> {
        if !self.verifies_segments() {
            self.segment_verifies = None;
            return None;
        }
        let view = self.consensus().view();
        let namespace_raw = self.namespace().inner();
        let chain = self.segment_chain.as_deref()?;
        let state = self
            .segment_verifies
            .as_deref_mut()
            .filter(|state| state.view() == view)?;
        let settled = state.finish(id, outcome, |start_offset| {
            chain.confirmed_record(start_offset)
        })?;
        let mut tally = VerifyTally {
            checked: settled.checked,
            unanswered: false,
        };
        if let Ok(SegmentVerifyReport {
            unanswered: Some(unanswered),
            ..
        }) = outcome
        {
            tally.unanswered = true;
            log_unanswered(namespace_raw, unanswered, settled.postponed);
        }
        for transition in &settled.transitions {
            log_transition(namespace_raw, transition);
        }
        if let Ok(report) = outcome {
            log_other_largest_timestamps(namespace_raw, &report.answered);
        }
        Some(tally)
    }
}

/// A `.log` whose metadata differs from the record only in its largest
/// timestamp is no finding, since replicas can recover other ones for the
/// same bytes.
fn log_other_largest_timestamps(namespace_raw: u64, answered: &[SegmentHeads]) {
    for heads in answered {
        if let ObjectHead::Found(held) = &heads.log
            && log_divergence(held, &heads.record).is_none()
            && log_metadata_differs(held, &heads.record)
        {
            warn!(
                namespace_raw,
                start_offset = heads.record.start_offset,
                end_offset = heads.record.end_offset,
                "a segment the partition stored is in the object store with another largest \
                 timestamp than the partition recorded"
            );
        }
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this replica confirms the segments at or below the tiered
    /// floor against the store: any replica of a tiered partition whose
    /// segments are its own, one that neither places its batches nor follows
    /// another cluster's log.
    const fn repairs_floor(&self) -> bool {
        self.is_tiered() && !self.keeps_long_term_log() && self.peer_log.is_none()
    }

    /// Whether [`Self::begin_floor_repair`] under the verifier `grant` would
    /// start a job.
    #[must_use]
    pub fn floor_repair_due(&self, grant: u64) -> bool {
        self.floor_repair_segments(grant).next().is_some()
    }

    /// Start a job that asks the store, under the shard's verifier `grant`,
    /// for the sealed segments at or below the tiered floor that no recorded
    /// advance confirmed. A replica holds such segments when a checkpoint
    /// let the WAL drop an advance before the chain recorded it, or when it
    /// started a new chain for a lost one under an existing floor. No later
    /// advance covers them, and eviction stops at the first of them. The
    /// caller runs the job under its scope and hands the result to
    /// [`Self::finish_floor_repair`] with its number.
    ///
    /// Runs on every replica, and only while the chain takes appends and
    /// records every applied advance, so the advances it adds do not wait
    /// behind a retry and do not stand in for an applied one.
    pub fn begin_floor_repair(&mut self, grant: u64) -> VerifyBegin {
        if !self.repairs_floor() {
            if let Some(chain) = self.segment_chain.as_deref_mut() {
                chain.floor_repair = None;
            }
            return VerifyBegin::Idle;
        }
        let segments: Vec<SegmentRecord> = self
            .floor_repair_segments(grant)
            .take(SEGMENT_VERIFY_BATCH_MAX)
            .copied()
            .collect();
        let last_asked = segments.last().map(|segment| segment.start_offset);
        // Counted after the pick: a retry falls due between two passes, so
        // the shard sees the partition due and gives it a job slot first.
        if let Some(state) = self
            .segment_chain
            .as_deref_mut()
            .and_then(|chain| chain.floor_repair.as_deref_mut())
            .filter(|state| state.grant == grant)
        {
            state.passes = state.passes.saturating_add(1);
        }
        let (Some(prefix), Some(floor)) = (self.object_prefix(), self.tiered_floor()) else {
            return VerifyBegin::Idle;
        };
        let Some(chain) = self
            .segment_chain
            .as_deref_mut()
            .filter(|_| !segments.is_empty())
        else {
            return VerifyBegin::Idle;
        };
        let id = self.segment_verify_jobs + 1;
        self.segment_verify_jobs = id;
        let state = match &mut chain.floor_repair {
            Some(state) if state.grant == grant => state,
            slot => slot.insert(Box::new(FloorRepair::new(grant))),
        };
        // A job starts only once none of them waits for its record.
        state.raises.clear();
        let scope = TierScope::new();
        let token = scope.token();
        state.running = Some(RunningRepair {
            id,
            floor,
            last_asked,
            _scope: scope,
        });
        VerifyBegin::Job {
            id,
            job: SegmentVerifyJob { prefix, segments },
            scope: token,
        }
    }

    /// Take the result of the floor repair job numbered `id`. A segment the
    /// store holds as this replica records it gets the advance the primary
    /// would have sent, which the chain records like an applied one, so the
    /// segment may leave the disk. Returns how many segments got one, `None`
    /// for a result this replica does not wait for.
    ///
    /// The largest timestamp may differ, since boot can recover a smaller one
    /// for the same bytes. Where the store holds a larger one, the chain and
    /// the local segment take it first, so retention and timestamp polls do
    /// not lose the newest message once the segment left the disk, and a
    /// later job asks the store about the new record when its turn comes.
    ///
    /// A segment the store lacks, or holds otherwise, is asked for again once
    /// the floor moved, or after a number of passes of the segment cleaner
    /// that doubles with each job that gets such an answer at the same floor,
    /// up to `FLOOR_REPAIR_RETRY_PASSES_MAX`. Each segment waits from its own
    /// answer, so a job that asks again for the first of many refused
    /// segments does not hold back the rest. One the store did not answer
    /// for stopped the job: the next job starts after it, and asks for it
    /// again once it comes around to it.
    pub fn finish_floor_repair(
        &mut self,
        id: u64,
        outcome: &SegmentVerifyOutcome,
    ) -> Option<usize> {
        let repairs_floor = self.repairs_floor();
        let namespace_raw = self.namespace().inner();
        let floor = self.tiered_floor();
        let chain = self.segment_chain.as_deref_mut()?;
        if !repairs_floor {
            chain.floor_repair = None;
            return None;
        }
        let repair = chain.floor_repair.as_deref_mut()?;
        let running = repair.running.take_if(|running| running.id == id)?;
        let started_at = running.floor;
        // A cancelled job asked nothing that counts, so the next one starts
        // where it did.
        let Ok(report) = outcome else {
            return Some(0);
        };
        let unanswered_at = report
            .unanswered
            .as_ref()
            .map(|unanswered| unanswered.start_offset);
        // A job stops at the first HEAD without an answer, so the next one
        // starts after that segment, not after the last one this job picked:
        // a segment the store never answers for would otherwise hold back
        // every one after it in its job.
        repair.resume_after = unanswered_at.or(running.last_asked);
        let mut stored = Vec::new();
        let mut raised = Vec::new();
        let mut refused = false;
        for heads in &report.answered {
            let record = &heads.record;
            // The chain may have moved on while the job ran, and a segment
            // with a HEAD left unanswered is asked for again.
            if unanswered_at == Some(record.start_offset)
                || floor.is_none_or(|floor| record.end_offset > floor)
                || !chain.lacks_confirmation(record)
            {
                continue;
            }
            match stored_copy_finding(heads) {
                None => match larger_stored_max_timestamp(heads) {
                    Some(max_timestamp) => raised.push((*record, max_timestamp)),
                    None => stored.push(*record),
                },
                Some(finding) => {
                    warn!(
                        namespace_raw,
                        start_offset = record.start_offset,
                        end_offset = record.end_offset,
                        %finding,
                        "the object store does not hold a segment at or below the tiered floor \
                         as this replica records it, which stays on disk until the store holds it \
                         as recorded"
                    );
                    if let Some(state) = chain.floor_repair.as_deref_mut() {
                        state.refuse(started_at, record.start_offset);
                        refused = true;
                    }
                }
            }
        }
        if let Some(state) = chain.floor_repair.as_deref_mut() {
            if refused {
                state.back_off();
            }
            state.raises.extend(
                raised
                    .iter()
                    .map(|(record, max_timestamp)| (record.start_offset, *max_timestamp)),
            );
        }
        if let Some(Unanswered {
            start_offset,
            error,
        }) = &report.unanswered
        {
            debug!(
                namespace_raw,
                start_offset,
                %error,
                "the object store did not answer for a segment at or below the tiered floor, \
                 which the next job asks for again"
            );
        }
        self.record_stored_max_timestamps(&raised);
        for record in &stored {
            info!(
                namespace_raw,
                start_offset = record.start_offset,
                end_offset = record.end_offset,
                "the object store holds a segment at or below the tiered floor as this replica \
                 records it, which may leave the disk"
            );
            self.note_tiered_advance(AdvanceTieredFloor {
                start: record.start_offset,
                up_to: record.end_offset,
                hash: record.hash,
            });
        }
        Some(stored.len())
    }

    /// Have the tiering lane record, for each segment of `raised`, the larger
    /// largest timestamp the store holds it with, before the floor repair
    /// asks the store about it again.
    fn record_stored_max_timestamps(&mut self, raised: &[(SegmentRecord, u64)]) {
        let namespace_raw = self.namespace().inner();
        for (record, max_timestamp) in raised {
            info!(
                namespace_raw,
                start_offset = record.start_offset,
                end_offset = record.end_offset,
                recorded = record.max_timestamp,
                stored = max_timestamp,
                "the object store holds a segment at or below the tiered floor with a larger \
                 largest timestamp than this replica records, which the replica records before \
                 the segment may leave the disk"
            );
        }
        if !raised.is_empty()
            && let Some(prefix) = self.object_prefix()
        {
            self.request_tiering(prefix);
            self.notify_io();
        }
    }

    /// The segments the next floor repair job under the verifier `grant`
    /// asks the store for, from the first one after those the last job asked
    /// for, wrapping around to the front: none while a job runs, while an
    /// applied advance waits for its record or while a step toward a complete
    /// chain waits for its retry.
    fn floor_repair_segments(&self, grant: u64) -> impl Iterator<Item = &SegmentRecord> + '_ {
        let state = self
            .segment_chain
            .as_deref()
            .and_then(|chain| chain.floor_repair.as_deref())
            .filter(|state| state.grant == grant);
        let ready = self.repairs_floor()
            && self.pending_advances.is_empty()
            && !self.tiering_retry_pending()
            && state.is_none_or(|state| state.running.is_none())
            && self
                .segment_chain
                .as_deref()
                .is_none_or(|chain| chain.pending_raise().is_none());
        let chain = self.segment_chain.as_deref().filter(|_| ready);
        let after = state.and_then(|state| state.resume_after);
        chain
            .zip(self.tiered_floor())
            .into_iter()
            .flat_map(move |(chain, floor)| {
                chain
                    .unconfirmed_through(floor, after)
                    .filter(move |record| {
                        state.is_none_or(|state| !state.refused(floor, record.start_offset))
                    })
            })
    }
}

/// What a replica's floor repair knows of the segments of its chain, see
/// [`IggyPartition::begin_floor_repair`]. Nothing here is persisted, and a
/// chain that replaces the one it belongs to starts without it.
#[derive(Debug)]
pub struct FloorRepair {
    /// The grant of the shard's verifier this state was built under. A job
    /// of a revoked verifier counts for nothing.
    grant: u64,
    running: Option<RunningRepair>,
    /// The tiered floor at which the store answered for `refused`.
    refused_at: u64,
    /// The segments that the store lacks, or holds otherwise than this
    /// replica records them, by start offset, each with the count of
    /// `passes` at which it is asked for again while the floor stays. An
    /// idle partition's floor does not move, and no node uploads a segment at
    /// or below it again, but an operator can put the objects back.
    refused: BTreeMap<u64, u64>,
    /// The passes of the segment cleaner this state counted.
    passes: u64,
    /// The passes the segments of the next job with a refusal wait, doubled
    /// by each such job at the same floor up to
    /// [`FLOOR_REPAIR_RETRY_PASSES_MAX`].
    backoff: u32,
    /// The segments the store holds as recorded but with a larger largest
    /// timestamp, by start offset, each with the store's. The chain records
    /// it before the next job asks the store again.
    raises: BTreeMap<u64, u64>,
    /// The start offset of the last segment the last job asked the store
    /// about: the last one it picked, or the one whose HEAD went unanswered
    /// and stopped it. The next job starts after it and wraps around to the
    /// front, so the first segments of a long run cannot fill every job: a
    /// floor that moves on each pass asks for refused ones again at once, at
    /// a steady floor enough of them fall due again on each pass, and a
    /// segment the store never answers for is asked for last.
    resume_after: Option<u64>,
}

/// The passes of the segment cleaner that the floor repair waits after the
/// first refusal at a floor before it asks the store again.
const FLOOR_REPAIR_RETRY_PASSES_MIN: u32 = 2;

/// The most passes of the segment cleaner a refused segment waits to be
/// asked for again: an hour at the default interval of one minute.
const FLOOR_REPAIR_RETRY_PASSES_MAX: u32 = 64;

/// A floor repair job in flight.
#[derive(Debug)]
struct RunningRepair {
    id: u64,
    /// The tiered floor when the job started.
    floor: u64,
    /// The start offset of the last segment the job picked.
    last_asked: Option<u64>,
    /// The scope whose end stops the job.
    _scope: TierScope,
}

impl FloorRepair {
    const fn new(grant: u64) -> Self {
        Self {
            grant,
            running: None,
            refused_at: 0,
            refused: BTreeMap::new(),
            passes: 0,
            backoff: FLOOR_REPAIR_RETRY_PASSES_MIN,
            raises: BTreeMap::new(),
            resume_after: None,
        }
    }

    /// The start offset and the larger largest timestamp of each segment
    /// whose record waits to take the store's, in offset order.
    pub(crate) fn raises(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.raises
            .iter()
            .map(|(start_offset, max_timestamp)| (*start_offset, *max_timestamp))
    }

    /// Whether the store refused the segment starting at `start_offset` at
    /// the tiered floor `floor`, and its retry is not due yet.
    fn refused(&self, floor: u64, start_offset: u64) -> bool {
        self.refused_at == floor
            && self
                .refused
                .get(&start_offset)
                .is_some_and(|due| *due > self.passes)
    }

    /// Ask for the segment starting at `start_offset` again on the `backoff`th
    /// pass from now, unless the floor moves from `floor` first. A pass picks
    /// its segments before it counts, so that pass picks at a count of
    /// `backoff - 1` above the current one.
    fn refuse(&mut self, floor: u64, start_offset: u64) {
        if self.refused_at != floor {
            self.refused.clear();
            self.refused_at = floor;
            self.backoff = FLOOR_REPAIR_RETRY_PASSES_MIN;
        }
        let due = self
            .passes
            .saturating_add(u64::from(self.backoff.saturating_sub(1)));
        let _: Option<u64> = self.refused.insert(start_offset, due);
    }

    /// Let the segments the next job refuses wait twice as long as the ones
    /// this job refused.
    fn back_off(&mut self) {
        self.backoff = self
            .backoff
            .saturating_mul(2)
            .min(FLOOR_REPAIR_RETRY_PASSES_MAX);
    }
}

/// What keeps the answers from proving that the store holds the segment of
/// `heads` as recorded, `None` when they prove it.
fn stored_copy_finding(heads: &SegmentHeads) -> Option<Finding> {
    let ObjectHead::Found(log) = &heads.log else {
        return Some(Finding::Missing(SegmentObject::Log));
    };
    if let Some(divergence) = log_divergence(log, &heads.record) {
        return Some(Finding::Diverged(SegmentObject::Log, divergence));
    }
    match &heads.index {
        Some(ObjectHead::Found(index)) => index_divergence(index)
            .map(|divergence| Finding::Diverged(SegmentObject::Index, divergence)),
        Some(ObjectHead::NotFound) | None => Some(Finding::Missing(SegmentObject::Index)),
    }
}

/// The largest timestamp of the `.log` of `heads` when it is larger than the
/// one the record holds.
fn larger_stored_max_timestamp(heads: &SegmentHeads) -> Option<u64> {
    let ObjectHead::Found(log) = &heads.log else {
        return None;
    };
    SegmentMetadata::try_from(&log.metadata)
        .ok()
        .map(|metadata| metadata.max_timestamp)
        .filter(|max_timestamp| *max_timestamp > heads.record.max_timestamp)
}

fn log_unanswered(namespace_raw: u64, unanswered: &Unanswered, postponed: bool) {
    let Unanswered {
        start_offset,
        error,
    } = unanswered;
    if postponed {
        warn!(
            namespace_raw,
            start_offset,
            %error,
            "the object store did not answer for a stored segment, which waits for the next pass"
        );
    } else {
        debug!(
            namespace_raw,
            start_offset,
            %error,
            "the object store did not answer for a stored segment, which this pass asks for again"
        );
    }
}

fn log_transition(namespace_raw: u64, transition: &Transition) {
    match transition {
        Transition::Found {
            record,
            finding: Finding::Missing(object),
        } => error!(
            namespace_raw,
            start_offset = record.start_offset,
            end_offset = record.end_offset,
            object = object.extension(),
            "a segment the partition stored is missing from the object store"
        ),
        Transition::Found {
            record,
            finding: Finding::Diverged(object, divergence),
        } => error!(
            namespace_raw,
            start_offset = record.start_offset,
            end_offset = record.end_offset,
            object = object.extension(),
            %divergence,
            "a segment the partition stored differs in the object store from what the partition \
             recorded"
        ),
        Transition::Cleared { record, finding } => info!(
            namespace_raw,
            start_offset = record.start_offset,
            end_offset = record.end_offset,
            object = finding.object().extension(),
            "a segment the partition stored is in the object store as recorded again"
        ),
    }
}
