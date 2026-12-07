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

//! The linked batch: a message batch that another cluster wrote, which a
//! partition stores with that cluster's offsets and timestamps.
//!
//! It has the layout of any message batch. Two bits of the flags byte of its
//! header mark it:
//!
//! ```text
//! [52] flags: bit 2 = linked  bit 3 = linked, after a gap
//! ```
//!
//! The server that stores a linked batch does not stamp it: `base_offset`,
//! `base_timestamp` and `batch_checksum` stay what the other cluster wrote.
//! The batch checksum does not cover the flags byte, so the checksum of a
//! linked batch is the one of the batch it was copied from.
//!
//! A linked batch continues the log it is appended to: its `base_offset` is
//! the offset after the log's last one. The second bit marks the one
//! exception, a batch whose `base_offset` is above that, because the other
//! cluster no longer holds the offsets between. The log continues at that
//! batch.
//!
//! Only a server sets the bits, on a batch it read from the other cluster.
//! A batch from a producer that carries one is refused, and a poll returns
//! a linked batch without them.

use crate::batch::{BATCH_HEADER_SIZE, BATCH_PRODUCER_OFFSET};

/// The bit of the batch header's flags byte that marks a linked batch.
pub const BATCH_LINKED: u8 = 1 << 2;

/// The bit of the batch header's flags byte that marks a linked batch whose
/// `base_offset` is above the offset after the log's last one. Set only
/// together with [`BATCH_LINKED`].
pub const BATCH_LINKED_AFTER_GAP: u8 = 1 << 3;

/// Both bits.
pub const LINKED_FLAGS: u8 = BATCH_LINKED | BATCH_LINKED_AFTER_GAP;

/// Where a linked batch starts in the log it is appended to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkedStart {
    /// At the offset after the log's last one.
    Next,
    /// Above it: the log continues at the batch's `base_offset`.
    AfterGap,
}

/// How the batch header in the first bytes of `bytes` marks a linked batch:
/// `None` for a batch that is not linked, and for a buffer too short to hold
/// a flags byte.
///
/// A header that carries [`BATCH_LINKED_AFTER_GAP`] without [`BATCH_LINKED`]
/// reads as not linked, and [`crate::batch::BatchHeader::decode`] refuses it.
#[must_use]
pub fn linked_start(bytes: &[u8]) -> Option<LinkedStart> {
    let flags = *bytes.get(BATCH_PRODUCER_OFFSET)?;
    if flags & BATCH_LINKED == 0 {
        None
    } else if flags & BATCH_LINKED_AFTER_GAP == 0 {
        Some(LinkedStart::Next)
    } else {
        Some(LinkedStart::AfterGap)
    }
}

/// Whether the batch header in the first bytes of `bytes` carries a linked
/// bit, also one that [`linked_start`] reads as not linked.
#[must_use]
pub fn carries_linked_flags(bytes: &[u8]) -> bool {
    bytes
        .get(BATCH_PRODUCER_OFFSET)
        .is_some_and(|flags| flags & LINKED_FLAGS != 0)
}

/// Mark the batch header in the first [`BATCH_HEADER_SIZE`] bytes of `bytes`
/// as linked, starting at `start`.
///
/// # Panics
/// When `bytes` is shorter than [`BATCH_HEADER_SIZE`].
pub fn mark_linked(bytes: &mut [u8], start: LinkedStart) {
    assert!(bytes.len() >= BATCH_HEADER_SIZE);
    let flags = &mut bytes[BATCH_PRODUCER_OFFSET];
    *flags &= !LINKED_FLAGS;
    *flags |= match start {
        LinkedStart::Next => BATCH_LINKED,
        LinkedStart::AfterGap => LINKED_FLAGS,
    };
}

/// Clear the linked bits of the batch header in the first
/// [`BATCH_HEADER_SIZE`] bytes of `bytes`, which leaves the batch as the
/// other cluster stored it.
///
/// # Panics
/// When `bytes` is shorter than [`BATCH_HEADER_SIZE`].
pub fn clear_linked(bytes: &mut [u8]) {
    assert!(bytes.len() >= BATCH_HEADER_SIZE);
    bytes[BATCH_PRODUCER_OFFSET] &= !LINKED_FLAGS;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{BatchHeader, BatchProducer, calculate_batch_checksum};
    use crate::placement::BATCH_PLACED;

    const PARTITION_ID: u64 = 3;
    const ORIGIN_TIMESTAMP: u64 = 1_700_000_000_000_000;
    const BASE_OFFSET: u64 = 41;
    const BASE_TIMESTAMP: u64 = 1_700_000_000_000_500;

    fn stored_header(producer: Option<BatchProducer>) -> [u8; BATCH_HEADER_SIZE] {
        let mut header =
            BatchHeader::new(PARTITION_ID, ORIGIN_TIMESTAMP, BATCH_HEADER_SIZE as u64, 0);
        header.base_offset = BASE_OFFSET;
        header.base_timestamp = BASE_TIMESTAMP;
        header.producer = producer;
        header.batch_checksum = calculate_batch_checksum(&header, &[]);
        let mut bytes = [0; BATCH_HEADER_SIZE];
        header.encode_into(&mut bytes);
        bytes
    }

    #[test]
    fn given_a_stored_batch_when_marked_linked_should_decode_to_the_same_header() {
        let producer = BatchProducer::new(7, 1, 12).expect("a producer within the field limits");
        for producer in [None, Some(producer)] {
            let stored = stored_header(producer);
            let expected = BatchHeader::decode(&stored).expect("the stored header decodes");
            for start in [LinkedStart::Next, LinkedStart::AfterGap] {
                let mut linked = stored;
                mark_linked(&mut linked, start);

                assert_eq!(linked_start(&linked), Some(start));
                assert!(carries_linked_flags(&linked));
                let decoded = BatchHeader::decode(&linked).expect("a linked header decodes");
                assert_eq!(decoded, expected);
                assert_eq!(
                    calculate_batch_checksum(&decoded, &[]),
                    expected.batch_checksum,
                    "the linked bits must not change the batch checksum"
                );

                clear_linked(&mut linked);
                assert_eq!(linked, stored, "clearing must restore the stored bytes");
                assert_eq!(linked_start(&linked), None);
            }
        }
    }

    #[test]
    fn given_a_marked_batch_when_marked_again_should_carry_only_the_last_start() {
        let mut linked = stored_header(None);
        mark_linked(&mut linked, LinkedStart::AfterGap);
        mark_linked(&mut linked, LinkedStart::Next);

        assert_eq!(linked_start(&linked), Some(LinkedStart::Next));
    }

    #[test]
    fn given_linked_bits_no_server_writes_when_decoding_should_refuse_them() {
        let mut gap_only = stored_header(None);
        gap_only[BATCH_PRODUCER_OFFSET] |= BATCH_LINKED_AFTER_GAP;
        assert_eq!(linked_start(&gap_only), None);
        assert!(carries_linked_flags(&gap_only));
        assert!(BatchHeader::decode(&gap_only).is_err());

        let mut linked_and_placed = stored_header(None);
        mark_linked(&mut linked_and_placed, LinkedStart::Next);
        linked_and_placed[BATCH_PRODUCER_OFFSET] |= BATCH_PLACED;
        assert!(BatchHeader::decode(&linked_and_placed).is_err());
    }

    #[test]
    fn given_a_short_buffer_when_reading_the_linked_bits_should_find_none() {
        assert_eq!(linked_start(&[0xFF; BATCH_PRODUCER_OFFSET]), None);
        assert!(!carries_linked_flags(&[0xFF; BATCH_PRODUCER_OFFSET]));
    }
}
