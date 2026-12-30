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

//! The reads of one linked shadow partition that wait at the origin at
//! once.
//!
//! The first read of a chain starts at the shadow's next offset, and each
//! read after it asks the origin to start where the read before it ends.
//! The origin answers them in turn, so while one answer travels to the
//! shadow the next read already waits at the end of it. The answers are
//! taken in the order the reads went out, and each with the start the
//! origin gave it, which the answer before it tells.

use std::collections::VecDeque;

use peer_link::{FetchStart, FetchedPartition, PeerSession};

/// What came back for one read of the pipeline.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "an answer comes back for every partition of every read, into the slot that the \
              pipeline allocated for the read, so boxing it would allocate once per answer"
)]
pub enum Answer {
    /// `waited` says that the read waited out its wait, rather than
    /// returning with the messages of another partition. `session` is the
    /// link session that the answer came in.
    Fetched {
        fetched: FetchedPartition,
        waited: bool,
        session: PeerSession,
    },
    /// The link could not read.
    Failed,
}

/// The oldest answer, with the start the origin gave its read.
#[derive(Debug)]
pub struct Taken {
    pub requested: u64,
    /// The read continued a chain, so the origin chose its start. Its
    /// answer is used only when it continues the shadow exactly there.
    pub chained: bool,
    pub answer: Answer,
}

#[derive(Debug)]
struct Pipelined {
    seq: u64,
    from: u64,
    after: bool,
    /// The read went out with a chained start, so the origin keeps it in
    /// the chain of the partition and a `chain_after` read can follow it.
    chained: bool,
    answer: Option<Answer>,
}

#[derive(Debug)]
pub struct ReadPipeline {
    depth: usize,
    reads: VecDeque<Pipelined>,
    /// Where the read after the last answer taken starts: the origin starts
    /// the next read of the chain there, and the shadow goes on there once
    /// the pump proposed that answer.
    last_end: Option<u64>,
    /// No read joins until the pipeline is empty again.
    draining: bool,
    /// An answer came back since the pipeline was made or reset. Until
    /// then one read goes out at a time: a shadow far behind would otherwise
    /// pull several whole reads over the link before the catch-up from the
    /// origin's bucket learns that it is behind.
    grows: bool,
}

impl ReadPipeline {
    /// A pipeline of at most `depth` reads. One read sends plain offset
    /// reads, which the origin does not chain.
    #[must_use]
    pub fn new(depth: usize) -> Self {
        let depth = depth.max(1);
        Self {
            depth,
            reads: VecDeque::with_capacity(depth),
            last_end: None,
            draining: false,
            grows: false,
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.reads.is_empty()
    }

    /// Where [`Self::extend`] starts a read while none is out: the end of
    /// the answer taken last.
    #[must_use]
    pub const fn resumes_at(&self) -> Option<u64> {
        if self.reads.is_empty() {
            self.last_end
        } else {
            None
        }
    }

    /// Allow `depth` reads out from now on. A pipeline that grows from one
    /// read sends no chained read behind a plain one that is still out,
    /// since the origin keeps no chain of it.
    pub fn widen(&mut self, depth: usize) {
        self.depth = self.depth.max(depth);
    }

    /// Whether another read may go out now.
    #[must_use]
    pub const fn wants_read(&self) -> bool {
        !self.draining && self.reads.len() < self.depth && (self.grows || self.reads.is_empty())
    }

    /// The first read, from `from`, the shadow's next offset as the
    /// partition's follow gives it. Only for an empty pipeline.
    pub fn start(&mut self, seq: u64, from: u64) -> FetchStart {
        debug_assert!(self.reads.is_empty(), "a chain starts in an empty pipeline");
        self.last_end = None;
        self.draining = false;
        self.push_first(seq, from)
    }

    /// One more read while the partition hands over the answer taken last:
    /// behind the reads out, or, with none out, from where that answer
    /// ended. A large answer of small batches takes the pump several commits
    /// of the shadow's pipeline to propose, and one read at a time would
    /// otherwise wait for all of them. `None` while the pipeline is full or
    /// drains, before the first answer since it was made or reset, and
    /// while no answer was taken since.
    pub fn extend(&mut self, seq: u64) -> Option<FetchStart> {
        if !self.wants_read() {
            return None;
        }
        let Some(read) = self.reads.back() else {
            let end = self.last_end?;
            return Some(self.push_first(seq, end));
        };
        if !read.chained {
            return None;
        }
        // Any offset up to the end of the read before it would do, since
        // the origin starts the read there. This one costs a duplicate at
        // most when the origin has no read before it.
        let from = read.from;
        self.reads.push_back(Pipelined {
            seq,
            from,
            after: true,
            chained: true,
            answer: None,
        });
        Some(FetchStart::ChainAfter(from))
    }

    /// Keep what came back for the read `seq`. `false` for a read that
    /// the pipeline dropped since. A failure stops the pipeline from
    /// growing, since the chain behind it may be broken.
    pub fn answer(&mut self, seq: u64, answer: Answer) -> bool {
        let Some(read) = self.reads.iter_mut().find(|read| read.seq == seq) else {
            return false;
        };
        if matches!(answer, Answer::Failed) {
            self.draining = true;
        }
        read.answer = Some(answer);
        true
    }

    /// The oldest answer, once it came back.
    pub fn take(&mut self) -> Option<Taken> {
        let _: &Answer = self.reads.front()?.answer.as_ref()?;
        let read = self.reads.pop_front()?;
        let answer = read.answer?;
        let requested = match (read.after, self.last_end) {
            (true, Some(end)) => end.max(read.from),
            _ => read.from,
        };
        let end = match &answer {
            Answer::Fetched { fetched, .. } if fetched.status.is_ok() => {
                self.grows = true;
                fetched.next_offset.max(requested)
            }
            Answer::Fetched { .. } | Answer::Failed => requested,
        };
        self.last_end = Some(end);
        Some(Taken {
            requested,
            chained: read.after,
            answer,
        })
    }

    /// Drop every read out. Their answers are dropped when they come back.
    pub fn reset(&mut self) {
        self.reads.clear();
        self.last_end = None;
        self.draining = false;
        self.grows = false;
    }

    /// Send no more reads until the ones out came back.
    pub const fn drain(&mut self) {
        self.draining = true;
    }

    /// A read from `from` that starts a chain, a plain offset read for one
    /// read at a time.
    fn push_first(&mut self, seq: u64, from: u64) -> FetchStart {
        let chained = self.depth > 1;
        self.reads.push_back(Pipelined {
            seq,
            from,
            after: false,
            chained,
            answer: None,
        });
        if chained {
            FetchStart::ChainFrom(from)
        } else {
            FetchStart::Offset(from)
        }
    }
}

/// Whether the answer of a chained read starts exactly at `requested`, the
/// start the shadow expects the origin gave it. A chained answer proves no
/// gap: the shadow cannot tell that the origin chained it as expected, so
/// one that does not continue there is read again from the shadow's end. An
/// answer that read nothing of the partition takes nothing, so it fits.
#[must_use]
pub fn continues_at(fetched: &FetchedPartition, requested: u64) -> bool {
    if fetched.status.is_err() {
        return true;
    }
    fetched
        .batches
        .first()
        .map_or(fetched.next_offset == requested, |batch| {
            batch.first_offset() == requested
        })
}
