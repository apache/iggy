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

//! What the `checksum_body` of a prepare covers.
//!
//! The prepare identity covers `checksum_body`, so the body is part of which
//! prepare an op is. Two prepares at one op with equal headers and different
//! batches must not share an identity, or replicas commit different messages
//! under one checksum. Lives here, not in the consensus crate, because the
//! partition WAL scan verifies it too and the two must agree byte for byte.

use super::Operation;
use super::header::frame_body;
use crate::batch::{
    BATCH_BASE_OFFSET_OFFSET, BATCH_BASE_TIMESTAMP_OFFSET, BATCH_CHECKSUM_OFFSET,
    BATCH_GAP_START_OFFSET, BATCH_HEADER_SIZE, BATCH_PRODUCER_OFFSET,
};
use crate::linked::LINKED_FLAGS;
use crate::placement::{self, PLACED_BATCH_SIZE};
use std::hash::Hasher;
use twox_hash::XxHash3_64;

/// The bytes of a prepare body that `checksum_body` covers, as two parts that
/// a hasher reads in order.
///
/// The body is [`frame_body`]. A `SendMessages` body is a batch, and its
/// primary writes some of its bytes after projection, once it knows the
/// offsets: the journal append stamps `base_offset`, `base_timestamp` and
/// `batch_checksum` and renews the checksum of a placed batch, and a client
/// batch that resumes an import above a gap gets the linked mark and the gap
/// start. The first part is a copy of the batch header with those header bytes
/// zeroed, and the second part is the rest of the body up to the checksum of a
/// placed batch. So the value sealed at projection still matches the prepare
/// every replica journals. Every other body is the second part alone.
#[must_use]
pub fn prepare_body_cover(
    operation: Operation,
    frame: &[u8],
    size: u32,
) -> (Option<[u8; BATCH_HEADER_SIZE]>, &[u8]) {
    let body = frame_body(frame, size);
    let Some(batch_header) = body
        .get(..BATCH_HEADER_SIZE)
        .filter(|_| operation == Operation::SendMessages)
    else {
        return (None, body);
    };
    let mut head = [0; BATCH_HEADER_SIZE];
    head.copy_from_slice(batch_header);
    for start in [
        BATCH_BASE_OFFSET_OFFSET,
        BATCH_BASE_TIMESTAMP_OFFSET,
        BATCH_CHECKSUM_OFFSET,
        BATCH_GAP_START_OFFSET,
    ] {
        head[start..start + size_of::<u64>()].fill(0);
    }
    head[BATCH_PRODUCER_OFFSET] &= !LINKED_FLAGS;
    let end = if placement::is_placed(body) && body.len() == PLACED_BATCH_SIZE {
        BATCH_HEADER_SIZE + placement::CHECKSUM_OFFSET
    } else {
        body.len()
    };
    (Some(head), &body[BATCH_HEADER_SIZE..end])
}

/// The `checksum_body` of a prepare of `operation`: XXH3 of
/// [`prepare_body_cover`], which for every operation but `SendMessages` is
/// XXH3 of the whole body.
#[must_use]
pub fn prepare_body_checksum(operation: Operation, frame: &[u8], size: u32) -> u128 {
    let (head, rest) = prepare_body_cover(operation, frame, size);
    let Some(head) = head else {
        return u128::from(XxHash3_64::oneshot(rest));
    };
    let mut hasher = XxHash3_64::new();
    hasher.write(&head);
    hasher.write(rest);
    u128::from(hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{BatchHeader, calculate_batch_checksum};
    use crate::consensus::HEADER_SIZE;
    use crate::linked::{LinkedStart, mark_linked};
    use crate::placement::{BATCH_PLACED, PLACEMENT_SIZE};

    const BLOB: usize = 96;
    /// Header bytes a primary may write after projection, counted from the
    /// batch header.
    const STAMPED: [std::ops::Range<usize>; 4] = [8..16, 16..24, 40..48, 72..80];

    fn frame(body: &[u8]) -> (Vec<u8>, u32) {
        let mut frame = vec![0xA5; HEADER_SIZE];
        frame.extend_from_slice(body);
        // A buffer longer than `size` must not reach the checksum.
        frame.extend_from_slice(&[0xFF; 32]);
        let size = u32::try_from(HEADER_SIZE + body.len()).expect("a test frame fits u32");
        (frame, size)
    }

    fn checksum(body: &[u8]) -> u128 {
        let (frame, size) = frame(body);
        prepare_body_checksum(Operation::SendMessages, &frame, size)
    }

    fn patterned(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| u8::try_from(index % 251).expect("below 251") | 1)
            .collect()
    }

    fn stamped(index: usize) -> bool {
        STAMPED.iter().any(|range| range.contains(&index))
    }

    #[test]
    fn given_a_body_of_another_operation_when_checksumming_should_hash_the_whole_body() {
        let body = patterned(BATCH_HEADER_SIZE + BLOB);
        let (frame, size) = frame(&body);
        for operation in [Operation::StoreConsumerOffset, Operation::CreateStream] {
            assert_eq!(
                prepare_body_checksum(operation, &frame, size),
                u128::from(XxHash3_64::oneshot(&body)),
                "{operation:?}"
            );
        }
    }

    #[test]
    fn given_a_whole_batch_when_one_byte_changes_should_change_the_checksum_unless_the_primary_stamps_it()
     {
        let mut body = patterned(BATCH_HEADER_SIZE + BLOB);
        body[BATCH_PRODUCER_OFFSET] = 0;
        let sealed = checksum(&body);
        for index in 0..body.len() {
            let mut changed = body.clone();
            changed[index] ^= 0x01;
            assert_eq!(
                checksum(&changed) == sealed,
                stamped(index),
                "byte {index} of the body"
            );
        }
        let mut linked = body.clone();
        linked[BATCH_PRODUCER_OFFSET] |= LINKED_FLAGS;
        assert_eq!(checksum(&linked), sealed, "the linked mark");
    }

    #[test]
    fn given_a_stamped_batch_when_an_import_marks_it_linked_should_keep_the_checksum() {
        let mut header = BatchHeader::new(3, 1_700_000_000_000_000, BATCH_HEADER_SIZE as u64, 0);
        header.base_offset = 41;
        header.base_timestamp = 1_700_000_000_000_500;
        header.batch_checksum = calculate_batch_checksum(&header, &[]);
        let mut stamped = [0; BATCH_HEADER_SIZE];
        header.encode_into(&mut stamped);
        let sealed = checksum(&stamped);
        for start in [LinkedStart::Next, LinkedStart::AfterGap { gap_start: 30 }] {
            let mut linked = stamped;

            mark_linked(&mut linked, start).expect("a stamped batch takes the mark");

            assert_ne!(linked, stamped, "{start:?} wrote nothing");
            assert_eq!(checksum(&linked), sealed, "{start:?}");
        }
    }

    #[test]
    fn given_a_placed_batch_when_one_byte_changes_should_change_the_checksum_unless_the_primary_stamps_it()
     {
        let mut body = patterned(PLACED_BATCH_SIZE);
        body[BATCH_PRODUCER_OFFSET] = BATCH_PLACED;
        let seal = BATCH_HEADER_SIZE + PLACEMENT_SIZE - size_of::<u64>()..PLACED_BATCH_SIZE;
        let sealed = checksum(&body);
        for index in 0..body.len() {
            let mut changed = body.clone();
            changed[index] ^= 0x01;
            assert_eq!(
                checksum(&changed) == sealed,
                stamped(index) || seal.contains(&index),
                "byte {index} of the placed batch"
            );
        }
    }
}
