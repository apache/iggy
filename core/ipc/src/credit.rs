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

//! Credits: the flow control of one link.
//!
//! iceoryx2 drops a chunk that arrives at a full subscriber buffer, and a
//! dropped chunk breaks the byte stream. A sender therefore counts the free
//! slots of its peer. Each chunk carries the total count of data chunks
//! that its sender took so far, and a sender keeps at most `window` data
//! chunks beyond the last count that it read.
//!
//! A chunk with an empty payload is a report. It carries only the header,
//! needs no credit and does not count as taken. At most two reports wait in
//! a buffer, so a buffer of `window + 2` slots never overflows.

use crate::chunk::ChunkHeader;
use thiserror::Error;

/// Smallest window. With a window of 1, a report for half a window is a
/// report after each chunk.
pub const MIN_WINDOW: u32 = 2;

/// Slots that a subscriber buffer needs beyond `window`, for reports.
pub const REPORT_SLOTS: u32 = 2;

/// A credit window below [`MIN_WINDOW`].
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("the credit window is {window}, and the minimum is {MIN_WINDOW}")]
pub struct WindowError {
    /// Requested window, in chunks.
    pub window: u32,
}

/// A credit window of at least [`MIN_WINDOW`] chunks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window(u32);

impl Window {
    /// # Errors
    ///
    /// Returns an error for a window below [`MIN_WINDOW`].
    pub const fn new(chunks: u32) -> Result<Self, WindowError> {
        if chunks < MIN_WINDOW {
            return Err(WindowError { window: chunks });
        }
        Ok(Self(chunks))
    }

    /// The window, in chunks.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// A credit rule that the peer broke. After a fault from
/// [`Credits::accept`], the link must close.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum CreditFault {
    /// The peer reports fewer taken chunks than in an earlier header.
    #[error("the peer reported {reported} taken chunks after it reported {last}")]
    Regressed {
        /// Newest count that the peer reported before this header.
        last: u64,
        /// Count of taken chunks in this header.
        reported: u64,
    },
    /// The peer reports more taken chunks than this side sent.
    #[error("the peer reported {reported} taken chunks, but only {sent} were sent")]
    Overrun {
        /// Data chunks that this side sent.
        sent: u64,
        /// Count of taken chunks in this header.
        reported: u64,
    },
    /// The peer sent a report that returns no credit. A peer sends a report
    /// only for chunks that it took after its last header, so the count of
    /// a report is above the count of every earlier header.
    #[error("the peer sent a report for {reported} taken chunks, which an earlier header reported")]
    NothingReturned {
        /// Count of taken chunks in this header.
        reported: u64,
    },
}

/// Credit state of one side of a link.
///
/// The writer of a side calls [`Credits::may_send`], [`Credits::mark_sent`],
/// [`Credits::stamp`] and [`Credits::report_due`]. The reader calls
/// [`Credits::accept`] for each inbound chunk.
#[derive(Debug)]
pub struct Credits {
    window: u64,
    /// Data chunks that this side sent.
    sent: u64,
    /// Newest count of taken chunks that the peer reported.
    peer_taken: u64,
    /// Data chunks that this side took from its inbound port.
    taken: u64,
    /// Value of `taken` in the newest header that this side sent.
    reported: u64,
}

impl Credits {
    /// Credits of a new link, which sent and took no chunk yet.
    #[must_use]
    pub const fn new(window: Window) -> Self {
        Self {
            window: window.get() as u64,
            sent: 0,
            peer_taken: 0,
            taken: 0,
            reported: 0,
        }
    }

    /// True if the peer has a free slot for one more data chunk.
    #[must_use]
    pub const fn may_send(&self) -> bool {
        self.sent - self.peer_taken < self.window
    }

    /// Counts one data chunk as sent.
    ///
    /// Call this before the `send` of the chunk. The peer can take the
    /// chunk and report it before `send` returns, and a reader on another
    /// thread then sees a report above a stale `sent`.
    pub const fn mark_sent(&mut self) {
        self.sent += 1;
    }

    /// Header for the next outbound chunk, data or report.
    #[must_use = "send the header, because the stamp marks its count as reported"]
    pub const fn stamp(&mut self) -> ChunkHeader {
        self.reported = self.taken;
        ChunkHeader { taken: self.taken }
    }

    /// True if at least half a window of taken chunks has no report yet.
    ///
    /// A writer sends a report only if this is true and it cannot send a
    /// data chunk now, for lack of data or for lack of credit. A data chunk
    /// carries the same header.
    #[must_use]
    pub const fn report_due(&self) -> bool {
        self.taken - self.reported >= self.window.div_ceil(2)
    }

    /// Applies one inbound chunk with a payload of `payload_len` bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the header reports fewer chunks than an earlier
    /// header, or more chunks than this side sent. A report that does not
    /// raise the count is an error too. The link must close.
    pub const fn accept(
        &mut self,
        header: ChunkHeader,
        payload_len: usize,
    ) -> Result<(), CreditFault> {
        if header.taken < self.peer_taken {
            return Err(CreditFault::Regressed {
                last: self.peer_taken,
                reported: header.taken,
            });
        }
        // Each report that passes raises the count, and the count stops at
        // `sent`. So a peer cannot keep a reader busy with reports alone.
        if payload_len == 0 && header.taken == self.peer_taken {
            return Err(CreditFault::NothingReturned {
                reported: header.taken,
            });
        }
        if header.taken > self.sent {
            return Err(CreditFault::Overrun {
                sent: self.sent,
                reported: header.taken,
            });
        }
        self.peer_taken = header.taken;
        if payload_len > 0 {
            self.taken += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use rand::RngExt;
    use rand_xoshiro::Xoshiro256PlusPlus;
    use rand_xoshiro::rand_core::SeedableRng;
    use std::collections::VecDeque;

    const SEEDS: u64 = 500;
    const STEPS: usize = 2_000;
    const PHASE_STEPS: usize = 40;

    /// One direction of a link: the subscriber buffer of the receiver.
    struct Buffer {
        chunks: VecDeque<(ChunkHeader, usize)>,
        window: usize,
    }

    impl Buffer {
        fn new(window: u32) -> Self {
            Self {
                chunks: VecDeque::new(),
                window: window as usize,
            }
        }

        fn push(&mut self, header: ChunkHeader, payload_len: usize, context: &str) {
            self.chunks.push_back((header, payload_len));
            let reports = self.chunks.iter().filter(|chunk| chunk.1 == 0).count();
            let data = self.chunks.len() - reports;
            assert!(data <= self.window, "{context}: {data} data chunks wait");
            assert!(
                reports <= REPORT_SLOTS as usize,
                "{context}: {reports} reports wait"
            );
        }
    }

    struct Side {
        credits: Credits,
        /// Data chunks that the application queued and the writer did not send yet.
        backlog: u64,
        delivered: u64,
    }

    impl Side {
        fn new(window: u32) -> Self {
            Self {
                credits: credits(window),
                backlog: 0,
                delivered: 0,
            }
        }

        /// One writer pass: a data chunk if possible, otherwise a report if one is due.
        fn write(&mut self, outbound: &mut Buffer, context: &str) -> bool {
            if self.backlog > 0 && self.credits.may_send() {
                self.credits.mark_sent();
                self.backlog -= 1;
                outbound.push(self.credits.stamp(), 1, context);
                true
            } else if self.credits.report_due() {
                outbound.push(self.credits.stamp(), 0, context);
                true
            } else {
                false
            }
        }

        fn read(&mut self, inbound: &mut Buffer, context: &str) -> bool {
            let Some((header, payload_len)) = inbound.chunks.pop_front() else {
                return false;
            };
            self.credits
                .accept(header, payload_len)
                .unwrap_or_else(|fault| panic!("{context}: {fault}"));
            if payload_len > 0 {
                self.delivered += 1;
            }
            true
        }
    }

    fn credits(window: u32) -> Credits {
        Credits::new(Window::new(window).unwrap())
    }

    #[test]
    fn window_below_two_is_rejected() {
        assert_eq!(Window::new(1), Err(WindowError { window: 1 }));
        assert_eq!(Window::new(MIN_WINDOW).map(Window::get), Ok(MIN_WINDOW));
    }

    #[test]
    fn sender_stops_at_one_window_and_resumes_after_a_report() {
        let mut credits = credits(4);
        for _ in 0..4 {
            assert!(credits.may_send());
            credits.mark_sent();
        }
        assert!(!credits.may_send());

        credits.accept(ChunkHeader { taken: 1 }, 0).unwrap();

        assert!(credits.may_send());
    }

    #[test]
    fn report_for_a_chunk_that_send_did_not_return_from_is_valid() {
        let mut credits = credits(4);
        credits.mark_sent();

        // The peer took the chunk and reported it before `send` returned.
        assert_eq!(credits.accept(ChunkHeader { taken: 1 }, 0), Ok(()));
    }

    #[test]
    fn report_above_sent_is_a_fault() {
        let mut credits = credits(4);
        credits.mark_sent();

        assert_eq!(
            credits.accept(ChunkHeader { taken: 2 }, 0),
            Err(CreditFault::Overrun {
                sent: 1,
                reported: 2
            })
        );
    }

    #[test]
    fn report_below_an_earlier_one_is_a_fault() {
        let mut credits = credits(4);
        credits.mark_sent();
        credits.mark_sent();
        credits.accept(ChunkHeader { taken: 2 }, 0).unwrap();

        assert_eq!(
            credits.accept(ChunkHeader { taken: 1 }, 0),
            Err(CreditFault::Regressed {
                last: 2,
                reported: 1
            })
        );
    }

    #[test]
    fn report_is_due_after_half_a_window_and_a_stamp_clears_it() {
        // Half of an odd window rounds up.
        let mut credits = credits(5);
        credits.accept(ChunkHeader::default(), 1).unwrap();
        credits.accept(ChunkHeader::default(), 1).unwrap();
        assert!(!credits.report_due());

        credits.accept(ChunkHeader::default(), 1).unwrap();
        assert!(credits.report_due());

        assert_eq!(credits.stamp(), ChunkHeader { taken: 3 });
        assert!(!credits.report_due());
    }

    #[test]
    fn report_that_returns_no_credit_is_a_fault() {
        // A new link, whose peer took no chunk yet.
        assert_eq!(
            credits(4).accept(ChunkHeader::default(), 0),
            Err(CreditFault::NothingReturned { reported: 0 })
        );

        let mut credits = credits(4);
        credits.mark_sent();
        credits.accept(ChunkHeader { taken: 1 }, 0).unwrap();
        assert_eq!(
            credits.accept(ChunkHeader { taken: 1 }, 0),
            Err(CreditFault::NothingReturned { reported: 1 })
        );
    }

    #[test]
    fn empty_chunk_does_not_count_as_taken() {
        let mut credits = credits(2);
        credits.mark_sent();
        credits.accept(ChunkHeader { taken: 1 }, 0).unwrap();

        assert_eq!(credits.stamp(), ChunkHeader { taken: 0 });
    }

    /// Two sides with random traffic and a random schedule. At most one
    /// window of data chunks and two reports wait in a buffer, so a buffer
    /// of `window + 2` slots never overflows. Every queued chunk arrives
    /// once the schedule is fair.
    #[test]
    fn random_schedules_never_overflow_and_never_stall() {
        for seed in 0..SEEDS {
            let mut prng = Xoshiro256PlusPlus::seed_from_u64(seed);
            let window = prng.random_range(MIN_WINDOW..=9);
            let mut sides = [Side::new(window), Side::new(window)];
            // buffers[0] carries chunks from side 0 to side 1.
            let mut buffers = [Buffer::new(window), Buffer::new(window)];
            let mut queued = [0_u64; 2];

            // A phase can stop the reader of a side or the traffic of a
            // side. A side with a stopped peer reader and no traffic of its
            // own sends reports only, which is the worst case for a buffer.
            let mut reads = [true; 2];
            let mut produces = [true; 2];
            for step in 0..STEPS {
                let context = format!("seed {seed} step {step} window {window}");
                if step % PHASE_STEPS == 0 {
                    reads = [prng.random_bool(0.6), prng.random_bool(0.6)];
                    produces = [prng.random_bool(0.6), prng.random_bool(0.6)];
                }
                let side = prng.random_range(0..2_usize);
                match prng.random_range(0..4_u8) {
                    0 if produces[side] => {
                        let burst = prng.random_range(1..=2 * u64::from(window));
                        sides[side].backlog += burst;
                        queued[side] += burst;
                    }
                    0 | 1 => {
                        sides[side].write(&mut buffers[side], &context);
                    }
                    _ if reads[side] => {
                        sides[side].read(&mut buffers[1 - side], &context);
                    }
                    _ => {}
                }
            }

            let context = format!("seed {seed} drain window {window}");
            loop {
                let mut progress = false;
                for side in 0..2 {
                    progress |= sides[side].write(&mut buffers[side], &context);
                    progress |= sides[side].read(&mut buffers[1 - side], &context);
                }
                if !progress {
                    break;
                }
            }

            assert_eq!(sides[1].delivered, queued[0], "{context}: side 0 stalled");
            assert_eq!(sides[0].delivered, queued[1], "{context}: side 1 stalled");
        }
    }
}
