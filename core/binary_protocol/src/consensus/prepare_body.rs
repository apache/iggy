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

use std::hash::Hasher;
use std::mem::offset_of;

use twox_hash::XxHash3_64;
use twox_hash::xxhash3_64::{DEFAULT_SECRET_LENGTH, RawHasher, SecretBuffer};

use super::header::frame_body;
use super::{AUTO_COMMIT_CLIENT_ID, Operation, PrepareHeader, RoutedRequestHeader};
use crate::batch::{
    BATCH_BASE_OFFSET_OFFSET, BATCH_BASE_TIMESTAMP_OFFSET, BATCH_CHECKSUM_OFFSET,
    BATCH_GAP_START_OFFSET, BATCH_HEADER_SIZE, BATCH_PRODUCER_OFFSET,
};
use crate::linked::{BATCH_LINKED, LINKED_FLAGS};
use crate::placement::{self, PLACED_BATCH_SIZE};

// Projection reads a routed request. Verification reads the resulting prepare.
const CLIENT_OFFSET: usize = offset_of!(PrepareHeader, client);
const _: () = assert!(CLIENT_OFFSET == offset_of!(RoutedRequestHeader, client));

/// XXH3 of the prepare body bounded by `size`.
///
/// Only local `SendMessages` batches need normalization. The primary stamps
/// their base offset, base timestamp, batch checksum and possibly a linked
/// mark and gap start after projection. Those fields hash as zero, and a
/// placed batch excludes its trailing placement checksum. Linked imports
/// carry their final source offsets and timestamps at projection and hash
/// in full, as do the bodies of all other operations.
#[must_use]
pub fn prepare_body_checksum(operation: Operation, frame: &[u8], size: u32) -> u128 {
    u128::from(BodyChecksum::for_prepare(operation, frame, size).finish())
}

/// An allocation-free checksum for callers that yield between chunks.
pub struct BodyChecksum<'a> {
    remaining: &'a [u8],
    hasher: Option<RawHasher<&'static [u8; DEFAULT_SECRET_LENGTH]>>,
}

impl<'a> BodyChecksum<'a> {
    /// Cover the entire byte slice without normalization.
    #[must_use]
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self {
            remaining: bytes,
            hasher: None,
        }
    }

    /// Apply the coverage rules of [`prepare_body_checksum`] once, before the first chunk.
    #[must_use]
    pub fn for_prepare(operation: Operation, frame: &'a [u8], size: u32) -> Self {
        let body = frame_body(frame, size);
        let Some((header, rest)) = body.split_first_chunk::<BATCH_HEADER_SIZE>() else {
            return Self::new(body);
        };
        // A local send resuming after an import gap also gets a linked mark,
        // but only the server's own linked requests arrive already stamped.
        if operation != Operation::SendMessages
            || (header[BATCH_PRODUCER_OFFSET] & BATCH_LINKED != 0
                && frame[CLIENT_OFFSET..CLIENT_OFFSET + size_of::<u128>()]
                    == AUTO_COMMIT_CLIENT_ID.to_le_bytes())
        {
            return Self::new(body);
        }
        let mut head = *header;
        for start in [
            BATCH_BASE_OFFSET_OFFSET,
            BATCH_BASE_TIMESTAMP_OFFSET,
            BATCH_CHECKSUM_OFFSET,
            BATCH_GAP_START_OFFSET,
        ] {
            head[start..start + size_of::<u64>()].fill(0);
        }
        head[BATCH_PRODUCER_OFFSET] &= !LINKED_FLAGS;
        let mut checksum = if placement::is_placed(body) && body.len() == PLACED_BATCH_SIZE {
            Self::new(&rest[..placement::CHECKSUM_OFFSET])
        } else {
            Self::new(rest)
        };
        checksum.write(&head);
        checksum
    }

    /// Hash one full chunk if more bytes would remain. A zero limit or the
    /// final chunk returns `false` and leaves the rest to [`Self::finish`].
    pub fn take_chunk(&mut self, limit: usize) -> bool {
        if limit == 0 || self.remaining.len() <= limit {
            return false;
        }
        let (chunk, rest) = self.remaining.split_at(limit);
        self.write(chunk);
        self.remaining = rest;
        true
    }

    /// Include all remaining bytes, using the one-shot path for contiguous input.
    #[must_use]
    pub fn finish(self) -> u64 {
        let Some(mut hasher) = self.hasher else {
            return XxHash3_64::oneshot(self.remaining);
        };
        hasher.write(self.remaining);
        hasher.finish()
    }

    fn write(&mut self, bytes: &[u8]) {
        self.hasher
            .get_or_insert_with(|| RawHasher::new(SecretBuffer::default()))
            .write(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{BatchHeader, calculate_batch_checksum};
    use crate::consensus::{Command, HEADER_SIZE};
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

    fn stamped_batch(base_timestamp: u64) -> [u8; BATCH_HEADER_SIZE] {
        let mut header = BatchHeader::new(3, 1_700_000_000_000_000, BATCH_HEADER_SIZE as u64, 0);
        header.base_offset = 41;
        header.base_timestamp = base_timestamp;
        header.batch_checksum = calculate_batch_checksum(&header, &[]);
        let mut stamped = [0; BATCH_HEADER_SIZE];
        header.encode_into(&mut stamped);
        stamped
    }

    #[test]
    fn given_a_local_batch_when_resuming_after_an_import_gap_should_keep_the_checksum() {
        let stamped = stamped_batch(1_700_000_000_000_500);
        let sealed = checksum(&stamped);
        for start in [LinkedStart::Next, LinkedStart::AfterGap { gap_start: 30 }] {
            let mut linked = stamped;

            mark_linked(&mut linked, start).expect("a stamped batch takes the mark");

            assert_ne!(linked, stamped, "{start:?} wrote nothing");
            assert_eq!(checksum(&linked), sealed, "{start:?}");
        }
    }

    #[test]
    fn given_a_linked_import_when_the_source_time_changes_should_change_the_prepare_identity() {
        for start in [LinkedStart::Next, LinkedStart::AfterGap { gap_start: 30 }] {
            let identity = |timestamp| {
                let mut batch = stamped_batch(timestamp);
                mark_linked(&mut batch, start).unwrap();
                let (mut frame, size) = frame(&batch);
                let request = RoutedRequestHeader {
                    command: Command::Request,
                    client: AUTO_COMMIT_CLIENT_ID,
                    operation: Operation::SendMessages,
                    size,
                    ..Default::default()
                };
                frame[..HEADER_SIZE].copy_from_slice(bytemuck::bytes_of(&request));
                let seal = prepare_body_checksum(request.operation, &frame, size);
                assert_eq!(seal, u128::from(XxHash3_64::oneshot(&batch)), "{start:?}");

                let prepare = PrepareHeader {
                    command: Command::Prepare,
                    client: request.client,
                    operation: request.operation,
                    checksum_body: seal,
                    size,
                    ..Default::default()
                };
                frame[..HEADER_SIZE].copy_from_slice(bytemuck::bytes_of(&prepare));
                assert_eq!(prepare_body_checksum(prepare.operation, &frame, size), seal);
                prepare.identity_checksum()
            };
            assert_ne!(
                identity(1_700_000_000_000_500),
                identity(1_700_000_000_000_501)
            );
        }
    }

    #[test]
    fn given_a_prepare_when_split_into_chunks_should_match_the_contiguous_bytes() {
        let mut batch = patterned(BATCH_HEADER_SIZE + BLOB);
        batch[BATCH_PRODUCER_OFFSET] = 0;
        let (frame, size) = frame(&batch);
        let whole = XxHash3_64::oneshot(&batch);
        for field in STAMPED {
            batch[field].fill(0);
        }
        let normalized = XxHash3_64::oneshot(&batch);
        for (operation, expected, remaining) in [
            (Operation::StoreConsumerOffset, whole, batch.len()),
            (Operation::SendMessages, normalized, BLOB),
        ] {
            for chunk_size in 1..=batch.len() + 1 {
                let mut checksum = BodyChecksum::for_prepare(operation, &frame, size);
                let mut chunks = 1;
                while checksum.take_chunk(chunk_size) {
                    chunks += 1;
                }
                assert_eq!(chunks, remaining.div_ceil(chunk_size));
                assert_eq!(checksum.finish(), expected, "{operation:?}, {chunk_size}");
            }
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
