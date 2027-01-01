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

use crate::fetch::{FetchedBatch, FetchedPartition};
use iggy_binary_protocol::WireError;

/// Why the records of a partition do not join into whole batches.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AssembleError {
    /// The record after a held piece is neither the rest of its batch nor the
    /// next batch. The held piece ended before `expected`, and the assembler
    /// dropped it.
    #[error(
        "the record at offset {found} does not follow the held one, which ends before {expected}"
    )]
    Discontinuity {
        /// The first offset after the held piece.
        expected: u64,
        /// The first offset in the next record.
        found: u64,
    },
    /// An empty read reached the peer's end while a piece was held, which
    /// the read that cut the piece had not, so the peer may no longer have
    /// the rest. The held piece ended before `held_end`, and the assembler
    /// dropped it.
    #[error(
        "an empty read reached the end of the peer, the next read starting at {next_offset}, \
         while the piece held there ends before {held_end}"
    )]
    EndReachedWhileHeld {
        /// The first offset after the held piece.
        held_end: u64,
        /// Where the next read starts after the empty read.
        next_offset: u64,
    },
    /// The pieces failed wire-format validation while being joined.
    #[error("the pieces of a batch do not join: {0}")]
    Join(#[from] WireError),
}

/// Joins the pieces of a batch that the limits of a fetch cut, for the
/// fetches of one partition in offset order.
///
/// A reply names no cut. A record that starts inside its batch shows it
/// (`FetchedBatch::is_head_cut`), but one that ends inside its batch looks
/// like a whole batch with fewer messages. Only the last record of a reply
/// can end inside its batch, and only when the read stopped before the last
/// committed message (`FetchedPartition::tail_may_be_cut`). The assembler
/// holds such a record until the next reply shows whether the rest follows.
/// That reply comes at once, because the messages after the cut exist. A read
/// that reached the last committed message holds nothing back. An empty read
/// that reaches the peer's end never releases the held record. It proves
/// neither that the record is the whole batch nor that the peer's end moved
/// back: the peer may have lost or replaced the batch, or its retention may
/// have moved the next offset past the record while its end stayed put.
#[derive(Debug, Default)]
pub struct BatchAssembler {
    held: Option<FetchedBatch>,
}

impl BatchAssembler {
    /// Starts with no partial batch held.
    #[must_use]
    pub const fn new() -> Self {
        Self { held: None }
    }

    /// The record the assembler holds back, if any.
    #[must_use]
    pub const fn held(&self) -> Option<&FetchedBatch> {
        self.held.as_ref()
    }

    /// Forgets the held record, for a caller that starts over at another
    /// offset.
    pub const fn reset(&mut self) -> Option<FetchedBatch> {
        self.held.take()
    }

    /// Takes the records of one read of the partition and appends to `whole`
    /// every batch that is known to be complete, in offset order.
    ///
    /// The caller fetches next from `partition.next_offset` as usual. A
    /// partition that was not read changes nothing.
    ///
    /// A record that starts inside its batch with no held piece before it
    /// comes out as it is: the read began inside the batch, so the messages
    /// before it are not part of the read. `FetchedBatch::is_head_cut` tells
    /// it apart.
    ///
    /// # Errors
    /// Returns [`AssembleError::Discontinuity`] or
    /// [`AssembleError::EndReachedWhileHeld`] when the held piece cannot be
    /// completed, and drops it. The records of `partition` are dropped too,
    /// so the caller fetches again from the offset it chooses.
    pub fn push(
        &mut self,
        partition: FetchedPartition,
        whole: &mut Vec<FetchedBatch>,
    ) -> Result<(), AssembleError> {
        if partition.status.is_err() {
            return Ok(());
        }
        let tail_may_be_cut = partition.tail_may_be_cut();
        if partition.batches.is_empty() {
            if partition.reached_end()
                && let Some(held) = self.held.take()
            {
                // The read that held the record stopped before the peer's
                // last committed message. An end at or below the record now
                // means the peer moved back, and a log restored from an older
                // state can end there with other batches, so nothing proves
                // the record whole.
                return Err(AssembleError::EndReachedWhileHeld {
                    held_end: held.end_offset(),
                    next_offset: partition.next_offset,
                });
            }
            return Ok(());
        }
        whole.reserve(partition.batches.len());
        let last = partition.batches.len() - 1;
        for (position, record) in partition.batches.into_iter().enumerate() {
            let batch = match self.held.take() {
                Some(held) => {
                    if record.first_offset() != held.end_offset() {
                        return Err(AssembleError::Discontinuity {
                            expected: held.end_offset(),
                            found: record.first_offset(),
                        });
                    }
                    if record.header().base_offset == held.header().base_offset {
                        held.join(&record)?
                    } else {
                        whole.push(held);
                        record
                    }
                }
                None => record,
            };
            if position == last && tail_may_be_cut {
                self.held = Some(batch);
            } else {
                whole.push(batch);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{batch_record, fetched_batch, fetched_batch_with, partition_of};

    fn payloads(batch: &FetchedBatch) -> Vec<Vec<u8>> {
        batch
            .batch()
            .iter()
            .map(|message| message.payload.to_vec())
            .collect()
    }

    #[test]
    fn given_a_read_that_reached_the_end_when_pushed_should_release_every_batch() {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        let records = vec![
            fetched_batch(0, 0, &["a", "b"]),
            fetched_batch(2, 0, &["c"]),
        ];
        assembler
            .push(partition_of(records, 2, 3), &mut whole)
            .unwrap();
        assert_eq!(whole.len(), 2);
        assert!(assembler.held().is_none());
    }

    #[test]
    fn given_a_cut_tail_when_the_rest_arrives_should_join_the_original_batch() {
        let original = batch_record(7, 10, 0, &["one", "two", "three"]);
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(10, 0, &["one"])], 20, 11),
                &mut whole,
            )
            .unwrap();
        assert!(whole.is_empty());
        assert_eq!(assembler.held().unwrap().end_offset(), 11);
        assembler
            .push(
                partition_of(vec![fetched_batch(10, 1, &["two", "three"])], 12, 13),
                &mut whole,
            )
            .unwrap();
        assert!(assembler.held().is_none());
        assert_eq!(whole.len(), 1);
        let joined = &whole[0];
        assert!(!joined.is_head_cut());
        assert_eq!(joined.header().message_count, 3);
        assert_eq!(joined.bytes(), original.as_slice());
        joined.verify().unwrap();
        assert_eq!(
            payloads(joined),
            ["one", "two", "three"].map(|payload| payload.as_bytes().to_vec())
        );
    }

    fn join_error(held: FetchedBatch, rest: FetchedBatch) -> AssembleError {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(partition_of(vec![held], 20, 11), &mut whole)
            .unwrap();
        let error = assembler
            .push(partition_of(vec![rest], 12, 13), &mut whole)
            .unwrap_err();
        assert!(whole.is_empty());
        assert!(assembler.held().is_none());
        error
    }

    #[test]
    fn given_a_held_piece_with_a_damaged_header_when_the_rest_arrives_should_refuse_to_join() {
        let held = fetched_batch_with(10, 0, &["one"], false, |header| {
            header.origin_timestamp += 1;
        });
        let rest = fetched_batch(10, 1, &["two", "three"]);
        let error = join_error(held, rest);
        assert!(matches!(error, AssembleError::Join(_)));
    }

    #[test]
    fn given_a_rest_with_a_damaged_header_when_joined_should_refuse_to_join() {
        let held = fetched_batch(10, 0, &["one"]);
        let rest = fetched_batch_with(10, 1, &["two", "three"], false, |header| {
            header.base_timestamp += 1;
        });
        let error = join_error(held, rest);
        assert!(matches!(error, AssembleError::Join(_)));
    }

    #[test]
    fn given_pieces_with_conflicting_batch_headers_when_joined_should_refuse_to_join() {
        let held = fetched_batch(10, 0, &["one"]);
        let rest = fetched_batch_with(10, 1, &["two", "three"], true, |header| {
            header.origin_timestamp += 1;
        });
        rest.verify().unwrap();
        let error = join_error(held, rest);
        assert!(matches!(error, AssembleError::Join(_)));
    }

    #[test]
    fn given_a_held_whole_batch_when_the_next_batch_arrives_should_release_both_in_order() {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(0, 0, &["a", "b"])], 9, 2),
                &mut whole,
            )
            .unwrap();
        assert!(whole.is_empty());
        assembler
            .push(
                partition_of(vec![fetched_batch(2, 0, &["c"])], 2, 3),
                &mut whole,
            )
            .unwrap();
        assert_eq!(whole.len(), 2);
        assert_eq!(whole[0].first_offset(), 0);
        assert_eq!(whole[1].first_offset(), 2);
    }

    #[test]
    fn given_a_held_piece_when_the_peers_end_moves_back_to_it_should_drop_it_and_report_the_gap() {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(0, 0, &["a"])], 5, 1),
                &mut whole,
            )
            .unwrap();
        assembler
            .push(partition_of(Vec::new(), 5, 1), &mut whole)
            .unwrap();
        assert!(assembler.held().is_some());

        let error = assembler
            .push(partition_of(Vec::new(), 0, 1), &mut whole)
            .unwrap_err();

        assert_eq!(
            error,
            AssembleError::EndReachedWhileHeld {
                held_end: 1,
                next_offset: 1
            }
        );
        assert_eq!(
            error.to_string(),
            "an empty read reached the end of the peer, the next read starting at 1, while the \
             piece held there ends before 1"
        );
        assert!(assembler.held().is_none());
        assert!(whole.is_empty());
    }

    #[test]
    fn given_a_held_piece_when_an_empty_read_reaches_an_end_past_it_should_drop_it_and_report_the_gap()
     {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(0, 0, &["a"])], 5, 1),
                &mut whole,
            )
            .unwrap();

        let error = assembler
            .push(partition_of(Vec::new(), 5, 6), &mut whole)
            .unwrap_err();

        assert_eq!(
            error,
            AssembleError::EndReachedWhileHeld {
                held_end: 1,
                next_offset: 6
            }
        );
        assert!(assembler.held().is_none());
        assert!(whole.is_empty());
    }

    #[test]
    fn given_a_held_piece_when_a_later_record_arrives_should_report_the_gap() {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(10, 0, &["one"])], 90, 11),
                &mut whole,
            )
            .unwrap();
        let error = assembler
            .push(
                partition_of(vec![fetched_batch(40, 0, &["x"])], 90, 41),
                &mut whole,
            )
            .unwrap_err();
        assert_eq!(
            error,
            AssembleError::Discontinuity {
                expected: 11,
                found: 40
            }
        );
        assert!(assembler.held().is_none());
        assert!(whole.is_empty());
    }

    #[test]
    fn given_a_read_that_starts_inside_a_batch_when_pushed_should_pass_the_piece_through() {
        let mut assembler = BatchAssembler::new();
        let mut whole = Vec::new();
        assembler
            .push(
                partition_of(vec![fetched_batch(10, 2, &["three"])], 12, 13),
                &mut whole,
            )
            .unwrap();
        assert_eq!(whole.len(), 1);
        assert!(whole[0].is_head_cut());
        assert_eq!(whole[0].first_offset(), 12);
    }
}
