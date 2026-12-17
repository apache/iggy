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
//! header mark it, and a batch after a gap records where the gap starts:
//!
//! ```text
//! [52] flags: bit 2 = linked  bit 3 = linked, after a gap
//! [72..80] gap_start, u64 little-endian, only with bit 3
//! ```
//!
//! The server that stores a linked batch does not stamp its `base_offset`
//! or `base_timestamp`: they stay what the other cluster wrote. It checks
//! the other cluster's batch checksum, then stamps one that also covers the
//! mark, so a flipped bit or gap start byte fails the checksum as any other
//! byte of the header would.
//!
//! A linked batch continues the log it is appended to: its `base_offset` is
//! the offset after the log's last one. The second bit marks the one
//! exception, a batch whose `base_offset` is above that, because the other
//! cluster no longer holds the offsets between. The log continues at that
//! batch, and the gap starts at the offset that was the log's next one.
//!
//! Only a server sets the bits, on a batch it read from the other cluster.
//! A batch from a producer that carries one is refused, and a poll returns
//! a linked batch without them, under the checksum the other cluster
//! stamped.

use crate::WireError;
use crate::batch::{
    BATCH_GAP_START_OFFSET, BATCH_PRODUCER_OFFSET, BatchIntegrity, decode_batch_slice_with,
};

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
    /// Above it: the log continues at the batch's `base_offset`. The log
    /// holds no offset from `gap_start`, the offset after its last one when
    /// the batch was appended, up to the batch.
    AfterGap {
        /// The offset after the log's last one when the batch was appended.
        gap_start: u64,
    },
}

impl LinkedStart {
    /// Whether the batch continues its log above a gap.
    #[must_use]
    pub const fn is_after_gap(self) -> bool {
        matches!(self, Self::AfterGap { .. })
    }

    /// The first offset of the gap before the batch, `None` for a batch that
    /// starts at the log's next offset.
    #[must_use]
    pub const fn gap_start(self) -> Option<u64> {
        match self {
            Self::Next => None,
            Self::AfterGap { gap_start } => Some(gap_start),
        }
    }
}

/// How the batch header in the first bytes of `bytes` marks a linked batch:
/// `None` for a batch that is not linked, and for a buffer too short to hold
/// the mark.
///
/// It reads the bytes and proves nothing: the checksum that covers the mark
/// is checked where the whole batch is.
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
        let gap_start = bytes.get(BATCH_GAP_START_OFFSET..BATCH_GAP_START_OFFSET + 8)?;
        Some(LinkedStart::AfterGap {
            gap_start: u64::from_le_bytes(gap_start.try_into().ok()?),
        })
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

/// Mark the whole batch `batch` as linked, starting at `start`, and stamp
/// the checksum that covers the mark. The caller has checked the batch's
/// own checksums, which this does not.
///
/// # Errors
/// What [`decode_batch_slice_with`] refuses of the batch's layout, and a
/// gap that does not start below the batch.
pub fn mark_linked(batch: &mut [u8], start: LinkedStart) -> Result<(), WireError> {
    restamp(batch, Some(start))
}

/// Clear the linked mark of the whole batch `batch` and stamp the checksum
/// of the batch as the other cluster stored it.
///
/// # Errors
/// What [`decode_batch_slice_with`] refuses of the batch's layout.
pub fn clear_linked(batch: &mut [u8]) -> Result<(), WireError> {
    restamp(batch, None)
}

fn restamp(batch: &mut [u8], linked: Option<LinkedStart>) -> Result<(), WireError> {
    let header = {
        let decoded = decode_batch_slice_with(batch, BatchIntegrity::LayoutOnly)?;
        let mut header = decoded.header;
        header.linked = linked;
        header.batch_checksum = header.checksum_for_blob(decoded.blob());
        header
    };
    if let Some(LinkedStart::AfterGap { gap_start }) = linked
        && gap_start >= header.base_offset
    {
        return Err(WireError::Validation(std::borrow::Cow::Borrowed(
            "a linked batch after a gap starts above its gap",
        )));
    }
    header.encode_into(batch);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{
        BATCH_HEADER_SIZE, BatchHeader, BatchProducer, calculate_batch_checksum, decode_batch_slice,
    };
    use crate::placement::BATCH_PLACED;

    const PARTITION_ID: u64 = 3;
    const ORIGIN_TIMESTAMP: u64 = 1_700_000_000_000_000;
    const BASE_OFFSET: u64 = 41;
    const BASE_TIMESTAMP: u64 = 1_700_000_000_000_500;
    const GAP_START: u64 = 30;
    const STARTS: [LinkedStart; 2] = [
        LinkedStart::Next,
        LinkedStart::AfterGap {
            gap_start: GAP_START,
        },
    ];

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

    fn marked(start: LinkedStart) -> [u8; BATCH_HEADER_SIZE] {
        let mut linked = stored_header(None);
        mark_linked(&mut linked, start).unwrap();
        linked
    }

    #[test]
    fn given_a_stored_batch_when_marked_linked_should_carry_the_mark_under_a_checksum_of_its_own() {
        let stamped = BatchProducer::new(7, 1, 12).expect("a producer within the field limits");
        for producer in [None, Some(stamped)] {
            let stored = stored_header(producer);
            let expected = BatchHeader::decode(&stored).expect("the stored header decodes");
            for start in STARTS {
                let mut linked = stored;
                mark_linked(&mut linked, start).unwrap();

                assert_eq!(linked_start(&linked), Some(start));
                assert!(carries_linked_flags(&linked));
                let decoded = decode_batch_slice(&linked)
                    .expect("the marked batch passes its checksum")
                    .header;
                assert_eq!(decoded.linked, Some(start));
                assert_ne!(
                    decoded.batch_checksum, expected.batch_checksum,
                    "the checksum covers the mark"
                );
                assert_eq!(
                    decoded.unlinked(&[]),
                    expected,
                    "the batch the other cluster stored"
                );

                clear_linked(&mut linked).unwrap();
                assert_eq!(linked, stored, "clearing must restore the stored bytes");
                assert_eq!(linked_start(&linked), None);
            }
        }
    }

    #[test]
    fn given_a_marked_batch_when_marked_again_should_carry_only_the_last_start() {
        let mut linked = marked(STARTS[1]);
        mark_linked(&mut linked, LinkedStart::Next).unwrap();

        assert_eq!(linked_start(&linked), Some(LinkedStart::Next));
        assert_eq!(
            linked[BATCH_GAP_START_OFFSET..BATCH_GAP_START_OFFSET + 8],
            [0; 8]
        );
        assert!(decode_batch_slice(&linked).is_ok());
    }

    #[test]
    fn given_a_flipped_linked_bit_or_gap_start_byte_when_verifying_should_fail_the_checksum() {
        let mut flips = vec![
            (STARTS[0], BATCH_PRODUCER_OFFSET, BATCH_LINKED),
            (STARTS[0], BATCH_PRODUCER_OFFSET, BATCH_LINKED_AFTER_GAP),
            (STARTS[1], BATCH_PRODUCER_OFFSET, BATCH_LINKED),
        ];
        // Every byte of the gap start, by a bit that keeps it below the
        // batch, so the header still decodes and only the checksum refuses.
        flips.extend(
            (BATCH_GAP_START_OFFSET..BATCH_GAP_START_OFFSET + 8).map(|at| (STARTS[1], at, 1)),
        );
        for (start, at, bit) in flips {
            let mut flipped = marked(start);
            flipped[at] ^= bit;

            assert!(
                matches!(
                    decode_batch_slice(&flipped),
                    Err(WireError::InvalidBatchChecksum { .. } | WireError::Validation(_))
                ),
                "{start:?}: byte {at} ^ {bit:#x}"
            );
        }
        let mut next_as_after_gap = marked(STARTS[0]);
        next_as_after_gap[BATCH_PRODUCER_OFFSET] |= BATCH_LINKED_AFTER_GAP;
        assert!(
            matches!(
                decode_batch_slice(&next_as_after_gap),
                Err(WireError::InvalidBatchChecksum { .. })
            ),
            "a mark the server did not stamp decodes, and fails the checksum"
        );
    }

    #[test]
    fn given_a_gap_that_does_not_start_below_the_batch_when_marking_or_decoding_should_refuse_it() {
        for gap_start in [BASE_OFFSET, BASE_OFFSET + 1] {
            let mut linked = stored_header(None);
            assert!(mark_linked(&mut linked, LinkedStart::AfterGap { gap_start }).is_err());
            assert_eq!(linked, stored_header(None), "a refused mark writes nothing");

            let mut forged = marked(STARTS[1]);
            forged[BATCH_GAP_START_OFFSET..BATCH_GAP_START_OFFSET + 8]
                .copy_from_slice(&gap_start.to_le_bytes());
            assert!(BatchHeader::decode(&forged).is_err());
        }
    }

    #[test]
    fn given_linked_bits_no_server_writes_when_decoding_should_refuse_them() {
        let mut gap_only = stored_header(None);
        gap_only[BATCH_PRODUCER_OFFSET] |= BATCH_LINKED_AFTER_GAP;
        assert_eq!(linked_start(&gap_only), None);
        assert!(carries_linked_flags(&gap_only));
        assert!(BatchHeader::decode(&gap_only).is_err());

        let mut linked_and_placed = marked(LinkedStart::Next);
        linked_and_placed[BATCH_PRODUCER_OFFSET] |= BATCH_PLACED;
        assert!(BatchHeader::decode(&linked_and_placed).is_err());

        let mut gap_start_without_gap = marked(LinkedStart::Next);
        gap_start_without_gap[BATCH_GAP_START_OFFSET] = 1;
        assert!(
            BatchHeader::decode(&gap_start_without_gap).is_err(),
            "only a batch after a gap holds a gap start"
        );
    }

    #[test]
    fn given_a_short_buffer_when_reading_the_linked_bits_should_find_none() {
        assert_eq!(linked_start(&[0xFF; BATCH_PRODUCER_OFFSET]), None);
        assert!(!carries_linked_flags(&[0xFF; BATCH_PRODUCER_OFFSET]));
        assert_eq!(
            linked_start(&marked(STARTS[1])[..BATCH_GAP_START_OFFSET]),
            None
        );
    }
}
