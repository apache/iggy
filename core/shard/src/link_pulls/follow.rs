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

//! What the link does next for one linked shadow partition, decided from
//! the replies of the origin and of the partition alone, so that no socket
//! is needed to test it.

use std::time::{Duration, Instant};

use partitions::LinkedAppendError;
use peer_link::{BatchAssembler, FetchedBatch, FetchedPartition, LinkError};

use super::HandoverStop;

/// Where the pull of a linked shadow partition stands, as the
/// `geo_link_pull_state` gauge shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PullState {
    Pulling,
    /// The shadow takes the origin's sealed segments from the origin's
    /// bucket, and the link pulls the rest after them.
    CatchingUp,
    /// The link to the origin, or the origin's partition, does not answer.
    WaitingForLink,
    /// The origin's partition ends below the shadow's: the origin lost a
    /// tail that the shadow holds. Nothing is pulled until the origin's log
    /// passes the shadow's end again.
    OriginLostTail,
    /// The origin fenced the last read: the partition it holds is another
    /// incarnation than the one the read named. Either the topic was created
    /// again, or the origin node that served the read does not know its
    /// create yet. The link reads again after the backoff, asking that node
    /// for the route last, and the next read the origin answers ends the
    /// state.
    Fenced,
}

impl PullState {
    pub const ALL: [Self; 5] = [
        Self::Pulling,
        Self::CatchingUp,
        Self::WaitingForLink,
        Self::OriginLostTail,
        Self::Fenced,
    ];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Pulling => "pulling",
            Self::CatchingUp => "catching_up",
            Self::WaitingForLink => "waiting_for_link",
            Self::OriginLostTail => "origin_lost_tail",
            Self::Fenced => "fenced",
        }
    }
}

/// How a handed over batch continues the shadow's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoverGap {
    /// It starts at the log's next offset.
    Next,
    /// It starts above `from`, the log's next offset, and the origin no
    /// longer holds the offsets in between.
    AfterGap {
        /// The shadow offset at which the missing range starts.
        from: u64,
    },
}

/// One whole batch of the origin for the shadow partition to append.
#[derive(Debug)]
pub struct Handover {
    /// The whole batch to propose to the local partition.
    pub batch: FetchedBatch,
    /// Whether the shadow must skip missing offsets before this batch.
    pub gap: HandoverGap,
    /// The ranges of the gap before the batch, to count once the batch
    /// commits: only then does the shadow skip them. A batch that does not
    /// commit counts none, and the read that brings it again carries them
    /// again. Empty for a batch of the origin's bucket.
    pub skips: Vec<Skip>,
}

/// When the partition is read next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextRead {
    /// At once, from [`PartitionFollow::fetch_from`].
    Now,
    /// After [`PartitionFollow::backoff`].
    AfterBackoff,
    /// After the pause of a partition that waits for the origin's log.
    AfterPause,
    /// At once, a read of the last offset the shadow holds, alone in its
    /// request and without a wait, see [`Probed`].
    Probe,
    /// Never: the shadow partition takes no linked batch.
    Never,
}

/// What the pull does after the pump handled a handover.
#[derive(Debug)]
pub enum AfterHandover {
    Read(NextRead),
    /// The partition takes no batch now. `rest` goes to it once a commit
    /// frees its pipeline.
    WaitForRoom(Vec<Handover>),
    /// The partition is gone, or this replica no longer leads its log. A
    /// batch the pump proposed before still commits or fails on its own.
    Stop,
}

/// What the origin answered to the probe of the last offset a shadow holds.
///
/// A probe is a poll, whose reply always names the last offset the
/// partition holds, also when it returns no message. A fetch of several
/// chained reads leaves out the section of a partition it read nothing of,
/// the same for one that holds nothing at the start as for one whose read
/// did not run, as when the messages of another partition ended the wait
/// or the read before it in its chain did not answer in time, see
/// [`LinkError::NotRead`]. So a probe tells a lost tail apart from a read
/// that did not run: the origin's answer proves the one, and any refusal is
/// an error of the read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Probed {
    /// The last offset the origin's partition holds.
    pub current_offset: u64,
    /// Whether the poll returned a message.
    pub found: bool,
}

/// Offsets the shadow will never hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Skip {
    /// The first skipped offset.
    pub from: u64,
    /// The offset after the last skipped one.
    pub to: u64,
    /// Why the origin does not hand them over.
    pub reason: SkipReason,
}

impl Skip {
    /// How many offsets it skips.
    #[must_use]
    pub const fn offsets(&self) -> u64 {
        self.to - self.from
    }
}

/// Why the shadow skips offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    /// The origin no longer holds them: a read from `from` came back
    /// starting at `to`.
    Gone,
    /// The origin holds them inside a batch that starts below the shadow's
    /// end, and a partition appends only whole batches.
    InsideBatch,
}

/// What [`PartitionFollow::on_fetched`] decided.
#[derive(Debug)]
pub struct Step {
    /// The batches to append, each with the skips before it.
    pub handovers: Vec<Handover>,
    /// The offset an empty shadow starts at, when the origin no longer holds
    /// its first offsets. Not a skip: the shadow never held anything.
    pub starts_at: Option<u64>,
    /// The ranges the origin proved gone that no step of this pull proved
    /// before, to log now. A view change can lose the reply of the commit
    /// that counts a skip, and the next primary reads on past it, so the
    /// proof is the one point that always sees the range. A range that the
    /// origin proves again, as after the batch past it did not commit, is
    /// logged once only.
    pub proven: Vec<Skip>,
    pub next: NextRead,
}

impl Step {
    const fn without_batches(next: NextRead) -> Self {
        Self {
            handovers: Vec::new(),
            starts_at: None,
            proven: Vec::new(),
            next,
        }
    }

    /// The offsets that the handovers skip once they commit.
    #[cfg(test)]
    #[must_use]
    pub fn skipped(&self) -> u64 {
        self.handovers
            .iter()
            .flat_map(|handover| &handover.skips)
            .map(Skip::offsets)
            .sum()
    }
}

/// Offsets from `from` that the origin proved it no longer holds, up to
/// `to`. It stands while the shadow's next offset is `from`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProvenGap {
    from: u64,
    to: u64,
    /// Its ranges, which the batch after the gap carries.
    skips: Vec<Skip>,
}

/// The pull of one linked shadow partition.
///
/// Every read starts at [`Self::fetch_from`], and its reply goes to
/// [`Self::on_fetched`] with the offset the read started at. The shadow's
/// next offset passed to both is the partition's
/// `linked_next_offset`, read after the handovers of the step before were
/// proposed.
#[derive(Debug, Default)]
pub struct PartitionFollow {
    assembler: BatchAssembler,
    gap: Option<ProvenGap>,
    state: Option<PullState>,
    failures: u32,
    /// Handed over batches in a row that the partition did not commit. A
    /// read that answers does not reset it, so a deny that persists keeps
    /// the reads apart.
    denials: u32,
    /// The partition did not commit a batch since the last read was
    /// scheduled, so the next read waits.
    deferred: bool,
    origin_end: Option<u64>,
    /// The end of the last range in [`Step::proven`]. While this replica
    /// leads the partition, a batch that rolls back moves the log's end
    /// back, and the origin then proves the same ranges again, which stay
    /// logged. A pull that stops leading the partition starts again with a
    /// new follow.
    logged_to: u64,
}

impl PartitionFollow {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            assembler: BatchAssembler::new(),
            gap: None,
            state: None,
            failures: 0,
            denials: 0,
            deferred: false,
            origin_end: None,
            logged_to: 0,
        }
    }

    /// `Pulling` until a reply says otherwise.
    #[must_use]
    pub fn state(&self) -> PullState {
        self.state.unwrap_or(PullState::Pulling)
    }

    /// One past the last offset the origin committed at the last read, once
    /// a read answered.
    #[must_use]
    pub const fn origin_end(&self) -> Option<u64> {
        self.origin_end
    }

    /// How long to wait before the next read after failures or denied
    /// batches in a row, doubling from `min` up to `max`.
    #[must_use]
    pub fn backoff(&self, min: Duration, max: Duration) -> Duration {
        let doublings = self.failures.max(self.denials).saturating_sub(1).min(16);
        min.saturating_mul(1 << doublings).min(max)
    }

    /// When to read next instead of `next`: after the backoff, when the
    /// partition did not commit a batch since the last read was scheduled.
    /// Reading the origin again at once would bring the same batch back to
    /// a partition that keeps denying it.
    pub const fn next_read(&mut self, next: NextRead) -> NextRead {
        let deferred = self.deferred;
        self.deferred = false;
        if matches!(next, NextRead::Now) && deferred {
            NextRead::AfterBackoff
        } else {
            next
        }
    }

    /// Whether the partition denied a batch since its next read was last
    /// decided, so that no read goes out before [`Self::next_read`] sets
    /// the backoff, however many reads its pipeline allows.
    #[must_use]
    pub const fn holds_reads(&self) -> bool {
        self.deferred
    }

    /// The partition committed a handed over batch, so it takes them again.
    pub const fn on_committed(&mut self) {
        self.denials = 0;
        self.deferred = false;
    }

    /// The partition did not commit a handed over batch: it denied it, as
    /// while its free-space reserve holds or after a view change, or its
    /// reply was lost.
    pub const fn on_not_committed(&mut self) {
        self.denials = self.denials.saturating_add(1);
        self.deferred = true;
    }

    /// The offset the next read starts at: after the piece of a batch the
    /// assembler holds, after a gap the origin proved, else the shadow's
    /// next offset.
    pub fn fetch_from(&mut self, shadow_next: u64) -> u64 {
        let resume = self.resume_at(shadow_next);
        match self.assembler.held() {
            Some(held) if held.first_offset() == resume => held.end_offset(),
            Some(_) => {
                let _: Option<FetchedBatch> = self.assembler.reset();
                resume
            }
            None => resume,
        }
    }

    /// Decide what the reply `fetched` of a read from `requested` means for
    /// a shadow whose next offset is `shadow_next`.
    pub fn on_fetched(
        &mut self,
        shadow_next: u64,
        requested: u64,
        fetched: FetchedPartition,
    ) -> Step {
        if let Err(error) = &fetched.status {
            if matches!(error, LinkError::NotRead) {
                return self.on_not_read(shadow_next, requested, true);
            }
            return self.on_failed(error);
        }
        if self.fetch_from(shadow_next) != requested {
            // The shadow moved since the read started, so the reply does not
            // continue it.
            let _: Option<FetchedBatch> = self.assembler.reset();
            return Step::without_batches(NextRead::Now);
        }
        self.failures = 0;
        let origin_end = fetched.current_offset.saturating_add(1);
        self.origin_end = Some(origin_end);
        let held_before = self.assembler.held().is_some();
        if fetched.batches.is_empty() && fetched.next_offset <= requested {
            if origin_end < requested {
                return Step::without_batches(self.lost_tail());
            }
            self.state = Some(PullState::Pulling);
            if fetched.reached_end() && held_before {
                return self.hand_over(shadow_next, requested, fetched);
            }
            return Step::without_batches(NextRead::Now);
        }
        self.state = Some(PullState::Pulling);
        self.hand_over(shadow_next, requested, fetched)
    }

    /// The read from `requested` brought nothing of the partition. `waited`
    /// says that the read waited out its wait, rather than returning with
    /// the messages of another partition before it read this one.
    pub fn on_not_read(&mut self, shadow_next: u64, requested: u64, waited: bool) -> Step {
        if self.fetch_from(shadow_next) != requested {
            let _: Option<FetchedBatch> = self.assembler.reset();
            return Step::without_batches(NextRead::Now);
        }
        self.failures = 0;
        // A read that waited out its wait and brought nothing may have
        // started past a tail the origin lost, though `waited` says only
        // that no partition of the fetch came back with messages. The rest of
        // a cut batch exists once its first piece came, so a read for it that
        // brings nothing hints at a lost tail: the piece is dropped, and the
        // next read starts at the shadow's end again. The probe of the
        // shadow's last offset decides whether the origin lost it.
        let held_piece = self.assembler.held().is_some();
        if waited && held_piece {
            let _: Option<FetchedBatch> = self.assembler.reset();
        }
        if waited && (held_piece || requested == shadow_next) && shadow_next > 0 {
            // The origin answers a read past its end as it answers a read at
            // its end, with nothing, so a lost tail looks like a quiet
            // partition until the shadow's last offset is read.
            return Step::without_batches(NextRead::Probe);
        }
        if self.state != Some(PullState::OriginLostTail) {
            self.state = Some(PullState::Pulling);
        }
        Step::without_batches(NextRead::Now)
    }

    /// What the probe of `probed`, the last offset of a shadow whose next
    /// offset is now `shadow_next`, found. Only an origin that answered with
    /// no message and a last offset below `probed` lost the tail.
    pub fn on_probed(&mut self, shadow_next: u64, probed: u64, answer: Probed) -> NextRead {
        if probed.checked_add(1) != Some(shadow_next) {
            // The shadow moved since the probe started.
            return NextRead::Now;
        }
        self.failures = 0;
        self.origin_end = Some(answer.current_offset.saturating_add(1));
        if !answer.found && answer.current_offset < probed {
            return self.lost_tail();
        }
        self.state = Some(PullState::Pulling);
        NextRead::Now
    }

    /// The partition took batches from the origin's bucket.
    pub const fn on_bucket_taken(&mut self) {
        self.state = Some(PullState::CatchingUp);
    }

    /// The whole fetch failed before any partition was read.
    pub const fn on_link_failed(&mut self) -> NextRead {
        self.failures = self.failures.saturating_add(1);
        self.state = Some(PullState::WaitingForLink);
        NextRead::AfterBackoff
    }

    /// The partition refused a handed over batch.
    pub fn on_refused(&mut self, error: LinkedAppendError) -> NextRead {
        let _: Option<FetchedBatch> = self.assembler.reset();
        self.gap = None;
        match error {
            // The log holds those offsets already. The next read starts at
            // the log's next offset.
            LinkedAppendError::RepeatsOffsets { .. } => NextRead::Now,
            // A batch before this one did not reach the log, so the
            // partition may deny the next batch too.
            LinkedAppendError::SkipsOffsets { .. } => NextRead::AfterBackoff,
            LinkedAppendError::NotLinked | LinkedAppendError::NotLinkedBatch => NextRead::Never,
        }
    }

    /// The partition did not take a batch now: its pipeline was full or it
    /// could not propose for a while. The batch is read again.
    pub fn on_not_accepted(&mut self) -> NextRead {
        let _: Option<FetchedBatch> = self.assembler.reset();
        self.failures = self.failures.saturating_add(1);
        NextRead::AfterBackoff
    }

    /// What to do once the pump handled a handover: `stop` says why it
    /// proposed no more of it, and `then` is when the step that brought the
    /// batches wanted the next read.
    pub fn after_handover(&mut self, stop: Option<HandoverStop>, then: NextRead) -> AfterHandover {
        match stop {
            None => AfterHandover::Read(then),
            Some(HandoverStop::Gone | HandoverStop::NotPrimary) => {
                let _: Option<FetchedBatch> = self.assembler.reset();
                self.gap = None;
                AfterHandover::Stop
            }
            Some(HandoverStop::NoRoom(rest)) => AfterHandover::WaitForRoom(rest),
            Some(HandoverStop::Refused(error)) => AfterHandover::Read(self.on_refused(error)),
            Some(HandoverStop::Malformed) => AfterHandover::Read(self.on_not_accepted()),
            Some(HandoverStop::BucketFenced) => {
                let _: Option<FetchedBatch> = self.assembler.reset();
                self.gap = None;
                AfterHandover::Read(NextRead::Now)
            }
        }
    }

    fn on_failed(&mut self, error: &LinkError) -> Step {
        let _: Option<FetchedBatch> = self.assembler.reset();
        let next = self.on_link_failed();
        // Any failed read backs off and reads again, a fence included. An
        // origin node whose metadata still lags the create of a recreated
        // topic fences a read of the new incarnation, though its history is
        // only behind, not gone, so one fence cannot stop the pull for good.
        // The scan stops the pull once the origin drops the member.
        if matches!(error, LinkError::Fenced) {
            self.state = Some(PullState::Fenced);
        }
        Step::without_batches(next)
    }

    /// A record failed its checksums. A partition refuses such a batch, so
    /// it is read again.
    fn on_damaged(&mut self) -> Step {
        let _: Option<FetchedBatch> = self.assembler.reset();
        self.failures = self.failures.saturating_add(1);
        Step::without_batches(NextRead::AfterBackoff)
    }

    fn lost_tail(&mut self) -> NextRead {
        let _: Option<FetchedBatch> = self.assembler.reset();
        self.state = Some(PullState::OriginLostTail);
        NextRead::AfterPause
    }

    fn resume_at(&mut self, shadow_next: u64) -> u64 {
        if let Some(gap) = &self.gap {
            if gap.from == shadow_next {
                return gap.to;
            }
            self.gap = None;
        }
        shadow_next
    }

    /// Turn the records of `fetched` into the whole batches that continue
    /// the shadow's log.
    fn hand_over(&mut self, shadow_next: u64, requested: u64, fetched: FetchedPartition) -> Step {
        let held_before = self.assembler.held().is_some();
        // The first record's offset proves the offsets below it gone, so a
        // damaged header must not get to claim a later one.
        let lead = match fetched.batches.first() {
            Some(record) if !held_before && record.verify().is_err() => {
                return self.on_damaged();
            }
            Some(record) => record.first_offset(),
            None => fetched.next_offset,
        };
        let mut whole = Vec::new();
        if self.assembler.push(fetched, &mut whole).is_err() {
            self.gap = None;
            return Step::without_batches(NextRead::Now);
        }
        // A read gives the offsets it finds in order from where it started,
        // so whatever lies below the first record it returned is gone. Only
        // a read that did not continue a held piece starts at a gap.
        let reported_to = self.resume_at(shadow_next);
        let mut proven_to = reported_to;
        if !held_before && requested <= proven_to {
            proven_to = proven_to.max(lead);
        }
        let mut skips = Skips {
            reported_to,
            logged_to: self.logged_to,
            empty_log: shadow_next == 0,
            pending: self
                .gap
                .as_ref()
                .map_or_else(Vec::new, |gap| gap.skips.clone()),
            step: Step::without_batches(NextRead::Now),
        };
        let mut log_next = shadow_next;
        let mut cursor = shadow_next;
        let mut broke = false;
        for batch in whole {
            let (first, end) = (batch.first_offset(), batch.end_offset());
            if end <= cursor {
                continue;
            }
            if batch.verify().is_err() {
                // Checked before its offsets move the cursor: a damaged
                // header would otherwise prove offsets gone that it never
                // held.
                let _: Option<FetchedBatch> = self.assembler.reset();
                self.failures = self.failures.saturating_add(1);
                skips.step.next = NextRead::AfterBackoff;
                broke = true;
                break;
            }
            if first > cursor {
                if first > proven_to {
                    // Not proven gone: read again from the log's end, which
                    // the next reply proves gone or fills.
                    let _: Option<FetchedBatch> = self.assembler.reset();
                    broke = true;
                    break;
                }
                skips.report(cursor, first, SkipReason::Gone);
                cursor = first;
            }
            if first < cursor || batch.is_head_cut() {
                skips.report(cursor, end, SkipReason::InsideBatch);
                cursor = end;
                continue;
            }
            let gap = if cursor > log_next {
                HandoverGap::AfterGap { from: log_next }
            } else {
                HandoverGap::Next
            };
            skips.hand_over(batch, gap);
            log_next = end;
            cursor = end;
        }
        if !broke && proven_to > cursor {
            // A reply without records that points past the log's end.
            skips.report(cursor, proven_to, SkipReason::Gone);
            cursor = proven_to;
        }
        self.logged_to = skips.logged_to;
        // A gap that the origin proved stays remembered while the shadow's
        // next offset is its `from`, see `resume_at`, so the next read starts
        // past it and the batch after it carries its skips. A gap after the
        // last handover replaces the one this step resumed past, which
        // otherwise stays while its batch does not commit.
        if cursor > log_next {
            self.gap = Some(ProvenGap {
                from: log_next,
                to: cursor,
                skips: skips.pending,
            });
        }
        skips.step
    }
}

/// The skips of one step. Each range is proven once while its gap stands,
/// and goes with the batch after it.
struct Skips {
    /// Offsets below it need no report: the shadow holds them, `pending`
    /// has them, or an empty shadow starts past them.
    reported_to: u64,
    /// Offsets below it were logged, see [`Step::proven`].
    logged_to: u64,
    /// The shadow holds nothing and no batch was handed over yet.
    empty_log: bool,
    /// The skips since the last handover, starting with those of the gap
    /// the step resumed past.
    pending: Vec<Skip>,
    step: Step,
}

impl Skips {
    fn report(&mut self, from: u64, to: u64, reason: SkipReason) {
        let from = from.max(self.reported_to);
        if from >= to {
            return;
        }
        self.reported_to = to;
        if self.empty_log {
            self.step.starts_at = Some(to);
            return;
        }
        self.pending.push(Skip { from, to, reason });
        let unlogged = from.max(self.logged_to);
        if unlogged < to {
            self.step.proven.push(Skip {
                from: unlogged,
                to,
                reason,
            });
            self.logged_to = to;
        }
    }

    fn hand_over(&mut self, batch: FetchedBatch, gap: HandoverGap) {
        self.step.handovers.push(Handover {
            batch,
            gap,
            skips: std::mem::take(&mut self.pending),
        });
        self.empty_log = false;
    }
}

/// When the link stores the shadow's committed offset on the origin: once
/// per `interval` at most, only when it moved, one store at a time.
#[derive(Debug, Default)]
pub struct PositionPacer {
    stored: Option<u64>,
    storing: bool,
    last_attempt: Option<Instant>,
}

impl PositionPacer {
    /// The offset to store now for a shadow whose committed offsets end
    /// before `committed_next`, or `None`. A `Some` starts a store that
    /// [`Self::on_stored`] or [`Self::on_failed`] ends.
    pub fn due(&mut self, committed_next: u64, now: Instant, interval: Duration) -> Option<u64> {
        let offset = committed_next.checked_sub(1)?;
        if self.storing
            || self.stored == Some(offset)
            || self
                .last_attempt
                .is_some_and(|last| now.saturating_duration_since(last) < interval)
        {
            return None;
        }
        self.storing = true;
        self.last_attempt = Some(now);
        Some(offset)
    }

    pub const fn on_stored(&mut self, offset: u64) {
        self.storing = false;
        self.stored = Some(offset);
    }

    pub const fn on_failed(&mut self) {
        self.storing = false;
    }

    /// The last offset the origin took.
    #[cfg(test)]
    #[must_use]
    pub const fn stored(&self) -> Option<u64> {
        self.stored
    }
}
