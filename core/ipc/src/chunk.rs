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

//! Chunks: the fixed-size samples that carry the byte stream of a link.
//!
//! A link is a byte stream, like a TCP connection. The sender cuts the
//! stream into chunks of at most `chunk` bytes, and the receiver accepts
//! any split. The packing rules below only raise the share of frames that
//! sit inside one chunk, which a client can pass on without a copy.

#[cfg(target_os = "linux")]
use iceoryx2::prelude::ZeroCopySend;
use std::num::NonZeroUsize;

/// User header of every chunk.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(target_os = "linux", derive(ZeroCopySend))]
#[repr(C)]
pub struct ChunkHeader {
    /// Total count of data chunks that the sender of this header took from
    /// its own inbound port. See [`crate::credit::Credits`].
    pub taken: u64,
}

/// The bytes that one chunk carries, as a range over the queued frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkSpan {
    /// Offset of the first byte inside the oldest queued frame.
    pub offset: usize,
    /// Byte count of the chunk. It is never zero.
    pub len: usize,
    /// Count of frames that end in this chunk. The caller removes that
    /// many frames from its queue after it copied the chunk.
    pub frames: usize,
}

impl ChunkSpan {
    /// The parts of `queue` that this chunk carries. `queue` yields the
    /// bytes of the queued frames, oldest first, in any split.
    pub fn segments<'a>(
        &self,
        queue: impl IntoIterator<Item = &'a [u8]>,
    ) -> impl Iterator<Item = &'a [u8]> {
        let mut skip = self.offset;
        let mut left = self.len;
        queue.into_iter().map_while(move |segment| {
            if left == 0 {
                return None;
            }
            let start = skip.min(segment.len());
            skip -= start;
            let part = &segment[start..];
            let part = &part[..part.len().min(left)];
            left -= part.len();
            Some(part)
        })
    }
}

/// Cuts a queue of frames into chunks.
///
/// - Whole frames share a chunk while they fit.
/// - A frame that does not fit in the rest of a chunk starts a new one.
/// - A frame that is larger than a chunk continues over the next chunks.
#[derive(Debug)]
pub struct ChunkPacker {
    chunk: usize,
    /// Bytes of the oldest queued frame that earlier chunks carried.
    offset: usize,
}

impl ChunkPacker {
    /// A packer for chunks of at most `chunk` bytes. It starts at the first
    /// byte of the oldest queued frame.
    #[must_use]
    pub const fn new(chunk: NonZeroUsize) -> Self {
        Self {
            chunk: chunk.get(),
            offset: 0,
        }
    }

    /// Plans the next chunk. `frames` yields the byte length of each queued
    /// frame, oldest first. Returns `None` for an empty queue.
    ///
    /// The packer keeps the offset inside the oldest frame between calls.
    /// The caller must send the planned chunk and remove `frames` frames
    /// from the front of its queue before the next call.
    pub fn next_span(
        &mut self,
        frames: impl IntoIterator<Item = NonZeroUsize>,
    ) -> Option<ChunkSpan> {
        let mut frames = frames.into_iter();
        let first = frames.next()?.get();
        let offset = self.offset;
        debug_assert!(offset < first, "the oldest frame changed between calls");
        let remaining = first.saturating_sub(offset);

        if remaining > self.chunk {
            self.offset += self.chunk;
            return Some(ChunkSpan {
                offset,
                len: self.chunk,
                frames: 0,
            });
        }

        let mut len = remaining;
        let mut count = 1;
        for frame in frames {
            if frame.get() > self.chunk - len {
                break;
            }
            len += frame.get();
            count += 1;
        }
        self.offset = 0;
        Some(ChunkSpan {
            offset,
            len,
            frames: count,
        })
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

    fn lengths(values: &[usize]) -> VecDeque<NonZeroUsize> {
        values
            .iter()
            .map(|&value| NonZeroUsize::new(value).unwrap())
            .collect()
    }

    #[test]
    fn span_takes_its_bytes_from_any_split_of_the_queue() {
        let span = ChunkSpan {
            offset: 3,
            len: 5,
            frames: 1,
        };
        let queue = [&b"ab"[..], &b"cde"[..], &b""[..], &b"fgh"[..], &b"ijk"[..]];

        let carried: Vec<u8> = span.segments(queue).flatten().copied().collect();

        assert_eq!(carried, b"defgh");
    }

    /// Runs the packer the way a writer does and returns the chunk lengths.
    fn drain(chunk: usize, queue: &mut VecDeque<NonZeroUsize>) -> Vec<ChunkSpan> {
        let mut packer = ChunkPacker::new(NonZeroUsize::new(chunk).unwrap());
        let mut spans = Vec::new();
        while let Some(span) = packer.next_span(queue.iter().copied()) {
            queue.drain(..span.frames);
            spans.push(span);
        }
        spans
    }

    #[test]
    fn empty_queue_gives_no_chunk() {
        assert_eq!(drain(64, &mut VecDeque::new()), []);
    }

    #[test]
    fn whole_frames_share_a_chunk_while_they_fit() {
        let spans = drain(100, &mut lengths(&[30, 30, 30, 30]));

        assert_eq!(
            spans,
            [
                ChunkSpan {
                    offset: 0,
                    len: 90,
                    frames: 3
                },
                ChunkSpan {
                    offset: 0,
                    len: 30,
                    frames: 1
                },
            ]
        );
    }

    #[test]
    fn frame_of_exactly_one_chunk_is_not_split() {
        let spans = drain(100, &mut lengths(&[100, 1]));

        assert_eq!(spans[0].len, 100);
        assert_eq!(spans[0].frames, 1);
        assert_eq!(spans[1].len, 1);
    }

    #[test]
    fn large_frame_starts_a_new_chunk_and_its_tail_takes_whole_frames() {
        let spans = drain(100, &mut lengths(&[10, 250, 40, 20]));

        assert_eq!(
            spans,
            [
                ChunkSpan {
                    offset: 0,
                    len: 10,
                    frames: 1
                },
                ChunkSpan {
                    offset: 0,
                    len: 100,
                    frames: 0
                },
                ChunkSpan {
                    offset: 100,
                    len: 100,
                    frames: 0
                },
                // 50 bytes of the large frame, then the 40 byte frame
                ChunkSpan {
                    offset: 200,
                    len: 90,
                    frames: 2
                },
                ChunkSpan {
                    offset: 0,
                    len: 20,
                    frames: 1
                },
            ]
        );
    }

    #[test]
    fn random_queues_keep_every_byte_in_order() {
        for seed in 0..SEEDS {
            let mut prng = Xoshiro256PlusPlus::seed_from_u64(seed);
            let chunk = prng.random_range(1..=64_usize);
            let frame_lens: Vec<usize> = (0..prng.random_range(1..=40))
                .map(|_| prng.random_range(1..=200_usize))
                .collect();

            // Each byte is (frame index, offset in frame).
            let expected: Vec<(usize, usize)> = frame_lens
                .iter()
                .enumerate()
                .flat_map(|(frame, &len)| (0..len).map(move |offset| (frame, offset)))
                .collect();

            let mut packer = ChunkPacker::new(NonZeroUsize::new(chunk).unwrap());
            let mut queue: VecDeque<(usize, usize)> =
                frame_lens.iter().copied().enumerate().collect();
            let mut sent = Vec::with_capacity(expected.len());
            while let Some(span) = packer.next_span(
                queue
                    .iter()
                    .map(|&(_, len)| NonZeroUsize::new(len).unwrap()),
            ) {
                assert!(span.len > 0, "seed {seed}: empty data chunk");
                assert!(span.len <= chunk, "seed {seed}: chunk over the limit");

                let mut left = span.len;
                let mut offset = span.offset;
                let mut ended = 0;
                for &(frame, len) in &queue {
                    if left == 0 {
                        break;
                    }
                    let take = left.min(len - offset);
                    sent.extend((offset..offset + take).map(|byte| (frame, byte)));
                    left -= take;
                    if offset + take == len {
                        ended += 1;
                    }
                    // A frame that fits in one chunk is never split.
                    if len <= chunk {
                        assert_eq!(take, len, "seed {seed}: small frame split");
                    }
                    offset = 0;
                }
                assert_eq!(left, 0, "seed {seed}: span longer than the queue");
                assert_eq!(ended, span.frames, "seed {seed}: wrong frame count");

                // The chunk is full enough: the next whole frame did not fit.
                queue.drain(..span.frames);
                if span.frames > 0
                    && let Some(&(_, next)) = queue.front()
                {
                    assert!(
                        next > chunk - span.len,
                        "seed {seed}: a frame that fits was left out"
                    );
                }
            }

            assert_eq!(sent, expected, "seed {seed}");
        }
    }
}
