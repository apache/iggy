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

//! The message batch: the one layout a `SendMessages` body, the replicated
//! prepare, the persisted segment record, and the poll reply all share.
//!
//! ```text
//! [batch header: 256 bytes][blob: message frames]
//! frame = [header: 48 bytes][payload][user_headers]
//! ```
//!
//! Producers encode this batch directly on the wire (after the routing
//! metadata section); the server stamps `partition_id`, `base_offset`, and
//! `base_timestamp` at ingestion/persistence and replicates the bytes
//! verbatim; polls serve the stored records back. There is no other message
//! encoding.

use crate::WireError;
use crate::linked::{BATCH_LINKED, LINKED_FLAGS, LinkedStart};
use std::hash::Hasher;
use twox_hash::XxHash3_64;

/// Size of the batch header. The remainder past the fields below is reserved
/// and must be zero.
pub const BATCH_HEADER_SIZE: usize = 256;

/// Size of a message frame header inside the blob.
pub const BATCH_MESSAGE_HEADER_SIZE: usize = 48;

/// Byte offset of `base_offset` inside the batch header.
pub const BATCH_BASE_OFFSET_OFFSET: usize = 8;

/// Byte offset of `base_timestamp` inside the batch header.
pub const BATCH_BASE_TIMESTAMP_OFFSET: usize = 16;

/// Byte offset of `batch_checksum` inside the batch header.
pub const BATCH_CHECKSUM_OFFSET: usize = 40;

/// Byte offset of `message_count` inside the batch header.
pub const BATCH_MESSAGE_COUNT_OFFSET: usize = 48;

/// Byte offset of the producer section of the batch header: a flags byte,
/// then the [`BatchProducer`] fields.
///
/// ```text
/// [52] flags: bit 0 = producer present, bit 1 = placed, bits 2 and 3 = linked
/// [53..56] zero
/// [56..64] producer_id  [64..66] epoch  [66..68] zero  [68..72] base_sequence
/// ```
pub const BATCH_PRODUCER_OFFSET: usize = 52;

/// Byte offset where the reserved region of the batch header starts.
pub const BATCH_RESERVED_OFFSET: usize = 72;

/// Byte offset of the gap start of a linked batch that continues its log
/// above a gap, the first eight bytes of the reserved region. Zero in every
/// other batch. See [`crate::linked`].
pub const BATCH_GAP_START_OFFSET: usize = BATCH_RESERVED_OFFSET;

const PRODUCER_PRESENT: u8 = 1;
const PRODUCER_ID_OFFSET: usize = 56;
const PRODUCER_EPOCH_OFFSET: usize = 64;
const PRODUCER_SEQUENCE_OFFSET: usize = 68;

/// Upper bound on a message's `timestamp_delta`: the field is a `u32`
/// microsecond delta against the batch `origin_timestamp`, so a single batch
/// spans at most ~71.6 minutes of producer clock.
pub const MAX_TIMESTAMP_DELTA_MICROS: u64 = u32::MAX as u64;

/// The idempotent producer that wrote a batch: its id, its epoch, and the
/// sequence number of the batch's first message.
///
/// The limits are Kafka's ranges, so the Kafka gateway passes the epoch and
/// the sequence of a Kafka batch through unchanged. [`Self::new`] enforces
/// them, so the fields are private.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BatchProducer {
    producer_id: u64,
    epoch: u16,
    base_sequence: u32,
}

impl BatchProducer {
    /// Largest producer id: `i64::MAX`, the range of a Kafka producer id.
    pub const PRODUCER_ID_MAX: u64 = i64::MAX as u64;
    /// Largest epoch: `i16::MAX`, the range of a Kafka producer epoch.
    pub const EPOCH_MAX: u16 = i16::MAX as u16;
    /// Sequences wrap to 0 after this value.
    pub const SEQUENCE_MAX: u32 = i32::MAX as u32;

    /// `None` when a field is above its maximum.
    #[must_use]
    pub const fn new(producer_id: u64, epoch: u16, base_sequence: u32) -> Option<Self> {
        if producer_id > Self::PRODUCER_ID_MAX
            || epoch > Self::EPOCH_MAX
            || base_sequence > Self::SEQUENCE_MAX
        {
            return None;
        }
        Some(Self {
            producer_id,
            epoch,
            base_sequence,
        })
    }

    /// Producer id, at most [`Self::PRODUCER_ID_MAX`].
    #[must_use]
    pub const fn producer_id(&self) -> u64 {
        self.producer_id
    }

    /// Producer epoch, at most [`Self::EPOCH_MAX`].
    #[must_use]
    pub const fn epoch(&self) -> u16 {
        self.epoch
    }

    /// Sequence number of the first message of the batch, at most [`Self::SEQUENCE_MAX`].
    #[must_use]
    pub const fn base_sequence(&self) -> u32 {
        self.base_sequence
    }

    /// The producer of the batch after this one, when this one holds `count`
    /// messages.
    #[must_use]
    pub const fn next(&self, count: u32) -> Self {
        Self {
            base_sequence: Self::advance(self.base_sequence, count),
            ..*self
        }
    }

    /// The sequence number of the last message of a batch of `count`
    /// messages, with the wrap after [`Self::SEQUENCE_MAX`].
    #[must_use]
    pub const fn last_sequence(&self, count: u32) -> u32 {
        Self::advance(self.base_sequence, count.saturating_sub(1))
    }

    /// `sequence` moved forward by `by`, with the wrap.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the remainder of a division by `SEQUENCE_MAX + 1` is at most `SEQUENCE_MAX`, \
                  which fits in u32"
    )]
    pub const fn advance(sequence: u32, by: u32) -> u32 {
        ((sequence as u64 + by as u64) % (Self::SEQUENCE_MAX as u64 + 1)) as u32
    }
}

/// The batch header.
///
/// A producer encodes it with `partition_id`, `base_offset`, and
/// `base_timestamp` zero; the server owns those three fields and stamps them
/// at ingestion (`partition_id`) and persistence (`base_offset`,
/// `base_timestamp`, plus the `batch_checksum` recompute).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHeader {
    /// Partition of the batch. Producers send zero, the server stamps it at admission.
    pub partition_id: u64,
    /// Offset that the `offset_delta` of each frame counts from. Producers send zero, the server
    /// stamps it when it appends the batch to the partition journal.
    pub base_offset: u64,
    /// Server append time in microseconds, the same for every message of the batch. Producers
    /// send zero, the server stamps it at the journal append.
    pub base_timestamp: u64,
    /// Producer time in microseconds that the `timestamp_delta` of each frame counts from: the
    /// earliest origin timestamp of the batch's messages.
    pub origin_timestamp: u64,
    /// Total batch size: `BATCH_HEADER_SIZE` + blob length.
    pub batch_length: u64,
    /// `XxHash3_64` of the header fields and the frame checksums, see
    /// [`calculate_batch_checksum`]. The producer computes it, and the server computes it again
    /// when it stamps the header.
    pub batch_checksum: u64,
    /// Number of message frames in the blob.
    pub message_count: u32,
    /// Set only for a batch of an idempotent producer. The partition writes
    /// a batch of one producer once, also when it is sent again.
    pub producer: Option<BatchProducer>,
    /// Set only for a batch that a server copied from another cluster, see
    /// [`crate::linked`]. The batch checksum covers it.
    pub linked: Option<LinkedStart>,
}

impl BatchHeader {
    /// A header with the given fields. `base_offset`, `base_timestamp` and `batch_checksum` are
    /// zero, and the batch has no producer.
    #[must_use]
    pub const fn new(
        partition_id: u64,
        origin_timestamp: u64,
        batch_length: u64,
        message_count: u32,
    ) -> Self {
        Self {
            partition_id,
            base_offset: 0,
            base_timestamp: 0,
            origin_timestamp,
            batch_length,
            batch_checksum: 0,
            message_count,
            producer: None,
            linked: None,
        }
    }

    /// # Errors
    /// [`WireError::UnexpectedEof`] on a short buffer;
    /// [`WireError::Validation`] on a `batch_length` smaller than the header,
    /// nonzero reserved bytes, or a gap start at or above `base_offset`.
    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        if bytes.len() < BATCH_HEADER_SIZE {
            return Err(WireError::UnexpectedEof {
                offset: 0,
                need: BATCH_HEADER_SIZE,
                have: bytes.len(),
            });
        }

        let batch_length = read_u64(bytes, 32);
        if batch_length < BATCH_HEADER_SIZE as u64 {
            return Err(WireError::Validation(std::borrow::Cow::Borrowed(
                "batch length must cover the batch header",
            )));
        }

        let base_offset = read_u64(bytes, 8);
        let linked = decode_linked(bytes, base_offset)?;
        let reserved_from = match linked {
            Some(LinkedStart::AfterGap { .. }) => BATCH_GAP_START_OFFSET + size_of::<u64>(),
            _ => BATCH_RESERVED_OFFSET,
        };
        // Every encoder zeroes the reserved region. Admitting nonzero bytes
        // would let unchecksummed data ride the header to disk and replicas.
        if bytes[reserved_from..BATCH_HEADER_SIZE]
            .iter()
            .any(|&reserved_byte| reserved_byte != 0)
        {
            return Err(WireError::Validation(std::borrow::Cow::Borrowed(
                "batch header reserved bytes must be zero",
            )));
        }

        Ok(Self {
            partition_id: read_u64(bytes, 0),
            base_offset,
            base_timestamp: read_u64(bytes, 16),
            origin_timestamp: read_u64(bytes, 24),
            batch_length,
            batch_checksum: read_u64(bytes, BATCH_CHECKSUM_OFFSET),
            message_count: read_u32(bytes, BATCH_MESSAGE_COUNT_OFFSET),
            producer: decode_producer(bytes)?,
            linked,
        })
    }

    /// # Panics
    /// Panics if `bytes` is shorter than [`BATCH_HEADER_SIZE`].
    pub fn encode_into(&self, bytes: &mut [u8]) {
        assert!(bytes.len() >= BATCH_HEADER_SIZE);
        bytes[..BATCH_HEADER_SIZE].fill(0);
        bytes[0..8].copy_from_slice(&self.partition_id.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.base_offset.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.base_timestamp.to_le_bytes());
        bytes[24..32].copy_from_slice(&self.origin_timestamp.to_le_bytes());
        bytes[32..40].copy_from_slice(&self.batch_length.to_le_bytes());
        bytes[BATCH_CHECKSUM_OFFSET..BATCH_CHECKSUM_OFFSET + 8]
            .copy_from_slice(&self.batch_checksum.to_le_bytes());
        bytes[BATCH_MESSAGE_COUNT_OFFSET..BATCH_MESSAGE_COUNT_OFFSET + 4]
            .copy_from_slice(&self.message_count.to_le_bytes());
        if let Some(producer) = self.producer {
            bytes[BATCH_PRODUCER_OFFSET] = PRODUCER_PRESENT;
            bytes[PRODUCER_ID_OFFSET..PRODUCER_ID_OFFSET + 8]
                .copy_from_slice(&producer.producer_id.to_le_bytes());
            bytes[PRODUCER_EPOCH_OFFSET..PRODUCER_EPOCH_OFFSET + 2]
                .copy_from_slice(&producer.epoch.to_le_bytes());
            bytes[PRODUCER_SEQUENCE_OFFSET..PRODUCER_SEQUENCE_OFFSET + 4]
                .copy_from_slice(&producer.base_sequence.to_le_bytes());
        }
        match self.linked {
            None => {}
            Some(LinkedStart::Next) => bytes[BATCH_PRODUCER_OFFSET] |= BATCH_LINKED,
            Some(LinkedStart::AfterGap { gap_start }) => {
                bytes[BATCH_PRODUCER_OFFSET] |= LINKED_FLAGS;
                bytes[BATCH_GAP_START_OFFSET..BATCH_GAP_START_OFFSET + 8]
                    .copy_from_slice(&gap_start.to_le_bytes());
            }
        }
    }

    /// The header of the batch that a linked batch copies, as the other
    /// cluster stored it: without the linked mark, and with the checksum of
    /// `blob` that it stamped. Any other header comes back as it is.
    #[must_use]
    pub fn unlinked(&self, blob: &[u8]) -> Self {
        if self.linked.is_none() {
            return *self;
        }
        let mut unlinked = Self {
            linked: None,
            ..*self
        };
        unlinked.batch_checksum = unlinked.checksum_for_blob(blob);
        unlinked
    }

    /// Total batch size in bytes (header + blob).
    ///
    /// # Panics
    /// Panics if `batch_length` exceeds `usize::MAX`.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the signature returns `usize` and `# Panics` states the failure. A length above \
                  `usize::MAX` exists only on a 32-bit target"
    )]
    pub fn total_size(&self) -> usize {
        usize::try_from(self.batch_length).expect("batch length exceeds usize::MAX")
    }

    /// # Errors
    /// [`WireError::Validation`] if `batch_length` does not cover the header
    /// or exceeds `usize`.
    pub fn blob_len(&self) -> Result<usize, WireError> {
        self.batch_length
            .checked_sub(BATCH_HEADER_SIZE as u64)
            .and_then(|len| usize::try_from(len).ok())
            .ok_or(WireError::Validation(std::borrow::Cow::Borrowed(
                "batch length must cover the batch header",
            )))
    }

    /// The checksum of this header over `blob`, see [`calculate_batch_checksum`].
    #[must_use]
    pub fn checksum_for_blob(&self, blob: &[u8]) -> u64 {
        calculate_batch_checksum(self, blob)
    }
}

/// A decoded batch borrowing its blob.
#[derive(Debug, Clone, Copy)]
pub struct BatchRef<'a> {
    /// The decoded batch header.
    pub header: BatchHeader,
    blob: &'a [u8],
}

impl<'a> BatchRef<'a> {
    /// A batch of `header` over `blob`. It checks nothing: [`decode_batch_slice`] is the checked
    /// way to get one.
    #[must_use]
    pub const fn new(header: BatchHeader, blob: &'a [u8]) -> Self {
        Self { header, blob }
    }

    /// Walks the message frames of the blob, see [`BatchIterator`].
    #[must_use]
    pub const fn iter(&self) -> BatchIterator<'a> {
        BatchIterator {
            blob: self.blob,
            position: 0,
        }
    }

    /// Walks the message frames of the blob with the byte range of each.
    #[must_use]
    pub const fn iter_with_offsets(&self) -> BatchIteratorWithOffsets<'a> {
        BatchIteratorWithOffsets {
            blob: self.blob,
            position: 0,
        }
    }

    /// The message frames after the batch header.
    #[must_use]
    pub const fn blob(&self) -> &'a [u8] {
        self.blob
    }

    /// Number of message frames, as the header states it.
    #[must_use]
    pub const fn message_count(&self) -> u32 {
        self.header.message_count
    }
}

impl<'a> IntoIterator for &BatchRef<'a> {
    type Item = BatchMessageView<'a>;
    type IntoIter = BatchIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// A message frame header inside the blob.
#[derive(Debug, Clone, Copy)]
pub struct BatchMessageHeader {
    /// `XxHash3_64` over `frame[8..48] || payload || user_headers`.
    pub checksum: u64,
    /// Message id, for example a UUID.
    pub id: u128,
    /// Offset of the message minus [`BatchHeader::base_offset`]. A producer sends the index of
    /// the frame in the batch.
    pub offset_delta: u32,
    /// Microsecond delta from [`BatchHeader::origin_timestamp`].
    pub timestamp_delta: u32,
    /// Byte length of the user headers, which follow the payload.
    pub user_headers_length: u32,
    /// Byte length of the payload. Zero is valid.
    pub payload_length: u32,
}

impl BatchMessageHeader {
    /// # Errors
    /// [`WireError::UnexpectedEof`] on a short buffer; [`WireError::Validation`]
    /// on nonzero reserved bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, WireError> {
        if bytes.len() < BATCH_MESSAGE_HEADER_SIZE {
            return Err(WireError::UnexpectedEof {
                offset: 0,
                need: BATCH_MESSAGE_HEADER_SIZE,
                have: bytes.len(),
            });
        }

        if read_u64(bytes, 40) != 0 {
            return Err(WireError::Validation(std::borrow::Cow::Borrowed(
                "message frame reserved bytes must be zero",
            )));
        }

        Ok(Self {
            checksum: read_u64(bytes, 0),
            id: read_u128(bytes, 8),
            offset_delta: read_u32(bytes, 24),
            timestamp_delta: read_u32(bytes, 28),
            user_headers_length: read_u32(bytes, 32),
            payload_length: read_u32(bytes, 36),
        })
    }

    /// Frame size: header + payload + user headers.
    #[must_use]
    pub const fn total_size(&self) -> usize {
        BATCH_MESSAGE_HEADER_SIZE + self.user_headers_length as usize + self.payload_length as usize
    }
}

/// A message frame view borrowing payload and user headers from the blob.
#[derive(Debug, Clone, Copy)]
pub struct BatchMessageView<'a> {
    /// The frame header.
    pub header: BatchMessageHeader,
    /// The user headers block, `user_headers_length` bytes, see
    /// [`WireUserHeaders`](crate::WireUserHeaders).
    pub user_headers: &'a [u8],
    /// The payload, `payload_length` bytes.
    pub payload: &'a [u8],
}

/// Infallible frame walk over a blob whose layout has already been proven by
/// [`decode_batch_slice_with`]: on an unvalidated blob it stops at the first
/// malformed frame instead of erroring.
pub struct BatchIterator<'a> {
    blob: &'a [u8],
    position: usize,
}

impl<'a> Iterator for BatchIterator<'a> {
    type Item = BatchMessageView<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.position >= self.blob.len() {
            return None;
        }

        let header = BatchMessageHeader::decode(&self.blob[self.position..]).ok()?;
        let start = self.position + BATCH_MESSAGE_HEADER_SIZE;
        let payload_end = start + header.payload_length as usize;
        let headers_end = payload_end + header.user_headers_length as usize;
        let payload = self.blob.get(start..payload_end)?;
        let user_headers = self.blob.get(payload_end..headers_end)?;
        self.position += header.total_size();
        Some(BatchMessageView {
            header,
            user_headers,
            payload,
        })
    }
}

/// A frame view plus its byte range inside the blob.
#[derive(Debug, Clone, Copy)]
pub struct BatchMessageViewWithOffsets<'a> {
    /// The frame.
    pub message: BatchMessageView<'a>,
    /// Byte offset of the frame header in the blob.
    pub start: usize,
    /// Byte offset just past the user headers of the frame in the blob.
    pub end: usize,
}

/// [`BatchIterator`] that also yields the byte range of each frame in the blob.
pub struct BatchIteratorWithOffsets<'a> {
    blob: &'a [u8],
    position: usize,
}

impl<'a> Iterator for BatchIteratorWithOffsets<'a> {
    type Item = BatchMessageViewWithOffsets<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.position >= self.blob.len() {
            return None;
        }

        let start = self.position;
        let header = BatchMessageHeader::decode(&self.blob[self.position..]).ok()?;
        let message_start = self.position + BATCH_MESSAGE_HEADER_SIZE;
        let payload_end = message_start + header.payload_length as usize;
        let headers_end = payload_end + header.user_headers_length as usize;
        let payload = self.blob.get(message_start..payload_end)?;
        let user_headers = self.blob.get(payload_end..headers_end)?;
        self.position += header.total_size();
        Some(BatchMessageViewWithOffsets {
            message: BatchMessageView {
                header,
                user_headers,
                payload,
            },
            start,
            end: self.position,
        })
    }
}

/// How much of a batch record [`decode_batch_slice_with`] proves before returning it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchIntegrity {
    /// Re-hash the batch and reject it unless it matches its own `batch_checksum`.
    Verify,
    /// Check the framing only, and hand back whatever it describes. The caller is
    /// accepting bytes that may not be the ones written.
    LayoutOnly,
}

/// Decode one batch record (`[256B header][blob]`), verifying the batch
/// checksum and every per-message checksum.
///
/// `body` may extend past the batch: readers walking a stream of records hand
/// in the rest of the buffer and step by `batch_length`. Callers whose buffer
/// is meant to BE the batch must reject the surplus themselves.
///
/// # Errors
/// [`WireError`] on a short or self-inconsistent record or a `batch_length` above
/// `usize::MAX`, and
/// [`WireError::InvalidBatchChecksum`] / [`WireError::InvalidMessageChecksum`]
/// on an integrity mismatch.
pub fn decode_batch_slice(body: &[u8]) -> Result<BatchRef<'_>, WireError> {
    decode_batch_slice_with(body, BatchIntegrity::Verify)
}

/// [`decode_batch_slice`] with the integrity level chosen by the caller.
///
/// Layout checks are not optional either way: a short or self-inconsistent
/// record is rejected regardless, because the caller would otherwise index
/// past it.
///
/// # Errors
/// See [`decode_batch_slice`]; [`BatchIntegrity::LayoutOnly`] skips only the
/// checksum comparison.
pub fn decode_batch_slice_with(
    body: &[u8],
    integrity: BatchIntegrity,
) -> Result<BatchRef<'_>, WireError> {
    let header = BatchHeader::decode(body)?;
    let blob_len = header.blob_len()?;
    // `blob_len` can fit a `usize` while `batch_length` does not (32-bit targets), and
    // `total_size` panics there, so the untrusted length is converted here.
    let total_size = usize::try_from(header.batch_length).map_err(|_| {
        WireError::Validation(std::borrow::Cow::Borrowed(
            "batch length exceeds the address space",
        ))
    })?;
    if body.len() < total_size {
        return Err(WireError::UnexpectedEof {
            offset: 0,
            need: total_size,
            have: body.len(),
        });
    }

    let blob = &body[BATCH_HEADER_SIZE..BATCH_HEADER_SIZE + blob_len];
    let batch = BatchRef { header, blob };
    match integrity {
        BatchIntegrity::Verify => {
            let expected_checksum = verify_and_recompute_batch_checksum(&batch)?;
            if header.batch_checksum != expected_checksum {
                return Err(WireError::InvalidBatchChecksum {
                    stored: header.batch_checksum,
                    computed: expected_checksum,
                    base_offset: header.base_offset,
                });
            }
        }
        BatchIntegrity::LayoutOnly => validate_batch_layout(&batch)?,
    }

    Ok(batch)
}

/// Batch checksum: streaming `XxHash3_64` over the six batch header meta
/// fields followed by each message's stored 8-byte checksum field in message
/// order - NOT the message bodies.
///
/// Bodies are bound only transitively: each per-message checksum already covers
/// `frame[8..48] || payload || user_headers`, so hashing the checksum fields
/// binds every body byte IFF a reader also re-verifies the per-message
/// checksums. Stamping hashes `N * 8` bytes instead of the whole blob;
/// validating decoders pay the one body pass as the per-message verify in
/// [`verify_and_recompute_batch_checksum`], which hashes the checksum-field
/// bytes in the same order so its recompute matches a compute here.
///
/// Assumes a well-formed blob whose frames tile exactly; every compute site
/// builds the blob and satisfies this.
#[must_use]
pub fn calculate_batch_checksum(header: &BatchHeader, blob: &[u8]) -> u64 {
    let mut checksum = BatchChecksum::new(header, blob);
    checksum.take_until(blob.len());
    checksum.finish()
}

/// [`calculate_batch_checksum`] taken a stretch of the blob at a time, for a
/// caller that lets other work run in between. Any split of the blob gives
/// the one-shot checksum.
pub struct BatchChecksum<'a> {
    hasher: XxHash3_64,
    frames: BatchIteratorWithOffsets<'a>,
}

impl<'a> BatchChecksum<'a> {
    /// The header fields hashed, and no message taken yet.
    #[must_use]
    pub fn new(header: &BatchHeader, blob: &'a [u8]) -> Self {
        let mut hasher = XxHash3_64::new();
        write_batch_header_fields(&mut hasher, header);
        Self {
            hasher,
            frames: BatchIteratorWithOffsets { blob, position: 0 },
        }
    }

    /// Take the messages that start before `end` of the blob.
    pub fn take_until(&mut self, end: usize) {
        while self.frames.position < end {
            let Some(framed) = self.frames.next() else {
                // The frame walk of the one-shot checksum ends here too.
                self.frames.position = self.frames.blob.len();
                return;
            };
            self.hasher
                .write(&self.frames.blob[framed.start..framed.start + 8]);
        }
    }

    /// The checksum of the messages taken so far.
    #[must_use]
    pub fn finish(&self) -> u64 {
        self.hasher.finish()
    }
}

/// [`verify_and_recompute_batch_checksum`] taken a stretch of the blob at a
/// time, for a caller that lets other work run in between.
///
/// A message that a stretch ends inside is hashed on into the next one, so
/// no split hashes a whole large message at once. Any split gives the
/// one-shot result.
pub struct BatchVerifier<'a> {
    hasher: XxHash3_64,
    frames: BatchIteratorWithOffsets<'a>,
    base_offset: u64,
    message_count: u32,
    verified: u32,
    covered: usize,
    /// The message the last stretch ended inside.
    open: Option<OpenMessage>,
}

/// A message whose cover [`BatchVerifier`] hashed up to `at` of the blob.
struct OpenMessage {
    hasher: XxHash3_64,
    at: usize,
    end: usize,
    stored: u64,
    offset: u64,
}

impl<'a> BatchVerifier<'a> {
    /// The header fields hashed, and no stretch of `blob` taken yet.
    #[must_use]
    pub fn new(header: &BatchHeader, blob: &'a [u8]) -> Self {
        let mut hasher = XxHash3_64::new();
        write_batch_header_fields(&mut hasher, header);
        Self {
            hasher,
            frames: BatchIteratorWithOffsets { blob, position: 0 },
            base_offset: header.base_offset,
            message_count: header.message_count,
            verified: 0,
            covered: 0,
            open: None,
        }
    }

    /// Verify the bytes of the blob before `end`.
    ///
    /// # Errors
    /// [`WireError::InvalidMessageChecksum`] on the first message that ends
    /// before `end` and does not match its checksum.
    pub fn verify_until(&mut self, end: usize) -> Result<(), WireError> {
        let blob = self.frames.blob;
        loop {
            if let Some(open) = &mut self.open {
                let stop = open.end.min(end);
                if stop <= open.at {
                    return Ok(());
                }
                open.hasher.write(&blob[open.at..stop]);
                open.at = stop;
                if open.at < open.end {
                    return Ok(());
                }
                let computed = open.hasher.finish();
                let (stored, offset, message_end) = (open.stored, open.offset, open.end);
                self.open = None;
                self.passed(stored, computed, offset, message_end)?;
                continue;
            }
            if self.frames.position >= end.min(blob.len()) {
                return Ok(());
            }
            let Some(framed) = self.frames.next() else {
                // The frame walk of the one-shot verify ends here too, and
                // `finish` refuses the frames for not tiling the blob.
                self.frames.position = blob.len();
                return Ok(());
            };
            let stored = framed.message.header.checksum;
            let offset = self
                .base_offset
                .saturating_add(u64::from(framed.message.header.offset_delta));
            self.hasher.write(&blob[framed.start..framed.start + 8]);
            let cover = framed.start + 8;
            if framed.end <= end {
                let computed = XxHash3_64::oneshot(&blob[cover..framed.end]);
                self.passed(stored, computed, offset, framed.end)?;
            } else {
                self.open = Some(OpenMessage {
                    hasher: XxHash3_64::new(),
                    at: cover,
                    end: framed.end,
                    stored,
                    offset,
                });
            }
        }
    }

    /// The batch checksum, once every message passed and the messages tile
    /// the blob. Verifies what no stretch did yet.
    ///
    /// # Errors
    /// As [`verify_and_recompute_batch_checksum`].
    pub fn finish(mut self) -> Result<u64, WireError> {
        self.verify_until(self.frames.blob.len())?;
        if self.verified != self.message_count || self.covered != self.frames.blob.len() {
            return Err(WireError::Validation(std::borrow::Cow::Borrowed(
                "batch frames do not tile message_count exactly",
            )));
        }
        Ok(self.hasher.finish())
    }

    const fn passed(
        &mut self,
        stored: u64,
        computed: u64,
        offset: u64,
        message_end: usize,
    ) -> Result<(), WireError> {
        if computed != stored {
            return Err(WireError::InvalidMessageChecksum {
                stored,
                computed,
                offset,
            });
        }
        self.verified += 1;
        self.covered = message_end;
        Ok(())
    }
}

pub(crate) fn write_batch_header_fields(hasher: &mut XxHash3_64, header: &BatchHeader) {
    hasher.write(&header.partition_id.to_le_bytes());
    hasher.write(&header.base_offset.to_le_bytes());
    hasher.write(&header.base_timestamp.to_le_bytes());
    hasher.write(&header.origin_timestamp.to_le_bytes());
    hasher.write(&header.batch_length.to_le_bytes());
    hasher.write(&header.message_count.to_le_bytes());
    // Hashed only when present, so a batch without a producer keeps the
    // checksum every earlier build computed for it.
    if let Some(producer) = header.producer {
        hasher.write(&[PRODUCER_PRESENT]);
        hasher.write(&producer.producer_id.to_le_bytes());
        hasher.write(&producer.epoch.to_le_bytes());
        hasher.write(&producer.base_sequence.to_le_bytes());
    }
    // The same for the linked mark: a batch another cluster wrote keeps its
    // checksum until a server marks it.
    match header.linked {
        None => {}
        Some(LinkedStart::Next) => hasher.write(&[BATCH_LINKED]),
        Some(LinkedStart::AfterGap { gap_start }) => {
            hasher.write(&[LINKED_FLAGS]);
            hasher.write(&gap_start.to_le_bytes());
        }
    }
}

/// The linked mark of a header whose length `decode` already checked. A gap
/// starts below the batch that continues the log above it.
fn decode_linked(bytes: &[u8], base_offset: u64) -> Result<Option<LinkedStart>, WireError> {
    let invalid = |reason| WireError::Validation(std::borrow::Cow::Borrowed(reason));
    match bytes[BATCH_PRODUCER_OFFSET] & LINKED_FLAGS {
        0 => Ok(None),
        BATCH_LINKED => Ok(Some(LinkedStart::Next)),
        LINKED_FLAGS => {
            let gap_start = read_u64(bytes, BATCH_GAP_START_OFFSET);
            if gap_start >= base_offset {
                return Err(invalid("a linked batch after a gap starts above its gap"));
            }
            Ok(Some(LinkedStart::AfterGap { gap_start }))
        }
        _ => Err(invalid("batch header producer section is malformed")),
    }
}

/// The producer section of a header whose length `decode` already checked.
fn decode_producer(bytes: &[u8]) -> Result<Option<BatchProducer>, WireError> {
    let invalid = || {
        WireError::Validation(std::borrow::Cow::Borrowed(
            "batch header producer section is malformed",
        ))
    };
    let flags = bytes[BATCH_PRODUCER_OFFSET];
    let section = &bytes[BATCH_PRODUCER_OFFSET + 1..BATCH_RESERVED_OFFSET];
    // The linked bits say where the batch came from and change nothing of
    // its layout, so a stored linked batch reads as the batch it copies.
    match flags & !LINKED_FLAGS {
        0 if section.iter().all(|&byte| byte == 0) => Ok(None),
        PRODUCER_PRESENT
            if bytes[BATCH_PRODUCER_OFFSET + 1..PRODUCER_ID_OFFSET]
                .iter()
                .chain(&bytes[PRODUCER_EPOCH_OFFSET + 2..PRODUCER_SEQUENCE_OFFSET])
                .all(|&byte| byte == 0) =>
        {
            BatchProducer::new(
                read_u64(bytes, PRODUCER_ID_OFFSET),
                read_u16(bytes, PRODUCER_EPOCH_OFFSET),
                read_u32(bytes, PRODUCER_SEQUENCE_OFFSET),
            )
            .map(Some)
            .ok_or_else(invalid)
        }
        _ => Err(invalid()),
    }
}

/// Verify every per-message checksum in `batch` and return the recomputed
/// batch checksum (see [`calculate_batch_checksum`]) from a single frame walk.
///
/// The per-message pass is the equal-integrity half of the scheme: the batch
/// value binds bodies only through the checksum fields, so a validating decode
/// must re-verify each message here or body corruption that leaves the
/// checksum field intact would pass. This is the one full-body pass a
/// validating decode pays; the caller then compares the returned value against
/// the stored `batch_checksum`.
///
/// # Errors
/// [`WireError::InvalidMessageChecksum`] on the first per-message mismatch;
/// [`WireError::Validation`] if the frames do not tile `message_count` exactly.
pub fn verify_and_recompute_batch_checksum(batch: &BatchRef<'_>) -> Result<u64, WireError> {
    let blob = batch.blob();
    let mut hasher = XxHash3_64::new();
    write_batch_header_fields(&mut hasher, &batch.header);
    let mut verified = 0u32;
    let mut covered = 0usize;
    for framed in batch.iter_with_offsets() {
        // Cover (`frame[8..48] || payload || user_headers`) hashed raw from the
        // blob, byte-exact with the encoder's, so a flipped body byte fails even
        // when the stored checksum field is left intact.
        let stored = framed.message.header.checksum;
        let expected = XxHash3_64::oneshot(&blob[framed.start + 8..framed.end]);
        if expected != stored {
            return Err(WireError::InvalidMessageChecksum {
                stored,
                computed: expected,
                offset: batch
                    .header
                    .base_offset
                    .saturating_add(u64::from(framed.message.header.offset_delta)),
            });
        }
        hasher.write(&blob[framed.start..framed.start + 8]);
        verified += 1;
        covered = framed.end;
    }
    if verified != batch.message_count() || covered != blob.len() {
        return Err(WireError::Validation(std::borrow::Cow::Borrowed(
            "batch frames do not tile message_count exactly",
        )));
    }
    Ok(hasher.finish())
}

/// Layout-only twin of [`verify_and_recompute_batch_checksum`]: prove the
/// frames tile `message_count` exactly without touching any checksum.
///
/// # Errors
/// [`WireError::Validation`] if the frames do not tile `message_count` exactly.
fn validate_batch_layout(batch: &BatchRef<'_>) -> Result<(), WireError> {
    let blob = batch.blob();
    let mut counted = 0u32;
    let mut covered = 0usize;
    for framed in batch.iter_with_offsets() {
        counted += 1;
        covered = framed.end;
    }
    if counted != batch.message_count() || covered != blob.len() {
        return Err(WireError::Validation(std::borrow::Cow::Borrowed(
            "batch frames do not tile message_count exactly",
        )));
    }
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(read_array(bytes, offset))
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(read_array(bytes, offset))
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(read_array(bytes, offset))
}

fn read_u128(bytes: &[u8], offset: usize) -> u128 {
    u128::from_le_bytes(read_array(bytes, offset))
}

/// Panics as indexing does when `offset + N` is past the end. Every caller checked the length of
/// `bytes` first.
fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(&bytes[offset..offset + N]);
    array
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consensus::{BodyChecksum, HEADER_SIZE, Operation, prepare_body_checksum};

    fn frame(id: u128, offset_delta: u32, timestamp_delta: u32, payload: &[u8]) -> Vec<u8> {
        let mut bytes = vec![0u8; BATCH_MESSAGE_HEADER_SIZE];
        bytes[8..24].copy_from_slice(&id.to_le_bytes());
        bytes[24..28].copy_from_slice(&offset_delta.to_le_bytes());
        bytes[28..32].copy_from_slice(&timestamp_delta.to_le_bytes());
        bytes[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        bytes.extend_from_slice(payload);
        let checksum = XxHash3_64::oneshot(&bytes[8..]);
        bytes[0..8].copy_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn batch_bytes(frames: &[Vec<u8>]) -> Vec<u8> {
        stamped_batch(&frames.concat(), u32::try_from(frames.len()).unwrap())
    }

    #[test]
    fn given_a_prepare_when_chunked_should_bind_the_ordered_message_checksums() {
        const CLIENT: u128 = 1;
        let messages = [
            frame(1, 0, 0, b"one"),
            frame(2, 1, 1, b"the second message"),
        ];
        let batch = batch_bytes(&messages);
        let mut bytes = vec![0; HEADER_SIZE];
        bytes.extend_from_slice(&batch);
        let size = u32::try_from(bytes.len()).unwrap();

        let mut covered = batch[..BATCH_HEADER_SIZE].to_vec();
        covered[BATCH_CHECKSUM_OFFSET..BATCH_CHECKSUM_OFFSET + size_of::<u64>()].fill(0);
        for message in &messages {
            covered.extend_from_slice(&message[..size_of::<u64>()]);
        }
        let expected = XxHash3_64::oneshot(&covered);
        for chunk in 1..=batch.len() {
            let mut checksum =
                BodyChecksum::for_prepare(Operation::SendMessages, CLIENT, &bytes, size);
            while checksum.take_chunk(chunk) {}
            assert_eq!(checksum.finish(), expected, "chunk size {chunk}");
        }

        *bytes.last_mut().unwrap() ^= 1;
        assert_eq!(
            prepare_body_checksum(Operation::SendMessages, CLIENT, &bytes, size),
            u128::from(expected)
        );
        assert!(matches!(
            decode_batch_slice(&bytes[HEADER_SIZE..]),
            Err(WireError::InvalidMessageChecksum { .. })
        ));
    }

    /// A batch of `blob` whose stored checksum matches its header, so that a
    /// decode can refuse it only for the rule a test breaks.
    fn stamped_batch(blob: &[u8], message_count: u32) -> Vec<u8> {
        let mut header = BatchHeader::new(
            7,
            1_000,
            u64::try_from(BATCH_HEADER_SIZE + blob.len()).unwrap(),
            message_count,
        );
        header.batch_checksum = header.checksum_for_blob(blob);
        let mut bytes = vec![0u8; BATCH_HEADER_SIZE];
        header.encode_into(&mut bytes);
        bytes.extend_from_slice(blob);
        bytes
    }

    /// The hasher after the header fields of a batch without a producer,
    /// hashed as every earlier build hashed them.
    fn header_fields_hasher(header: &BatchHeader) -> XxHash3_64 {
        let mut hasher = XxHash3_64::new();
        for field in [
            header.partition_id,
            header.base_offset,
            header.base_timestamp,
            header.origin_timestamp,
            header.batch_length,
        ] {
            hasher.write(&field.to_le_bytes());
        }
        hasher.write(&header.message_count.to_le_bytes());
        hasher
    }

    #[test]
    fn header_roundtrip() {
        let mut header = BatchHeader::new(1, 2, 300, 4);
        header.base_offset = 10;
        header.base_timestamp = 20;
        header.batch_checksum = 30;
        let mut bytes = vec![0u8; BATCH_HEADER_SIZE];
        header.encode_into(&mut bytes);
        let decoded = BatchHeader::decode(&bytes).unwrap();
        assert_eq!(decoded, header);
    }

    #[test]
    fn decode_verifies_checksums() {
        let bytes = batch_bytes(&[frame(1, 0, 0, b"first"), frame(2, 1, 5, b"second")]);
        let batch = decode_batch_slice(&bytes).unwrap();
        assert_eq!(batch.message_count(), 2);
        let views: Vec<_> = batch.iter().collect();
        assert_eq!(views[0].payload, b"first");
        assert_eq!(views[1].payload, b"second");
        assert_eq!(views[1].header.offset_delta, 1);
    }

    /// Every split of the blob into stretches, the stretches ending inside
    /// messages too, gives the one-shot verify's checksum, and fails at the
    /// message a flipped body byte is in.
    #[test]
    fn given_any_split_of_a_blob_when_verifying_in_stretches_should_give_the_one_shot_result() {
        let frames = [
            frame(1, 0, 0, b"first"),
            frame(2, 1, 5, &[7; 300]),
            frame(3, 2, 9, b""),
            frame(4, 3, 11, b"last"),
        ];
        let bytes = batch_bytes(&frames);
        let batch = decode_batch_slice(&bytes).unwrap();
        let one_shot = verify_and_recompute_batch_checksum(&batch).unwrap();
        let blob = batch.blob();
        // Strides that end in frame headers, in bodies and on boundaries.
        for stride in [1, 7, 48, 53, 64, 100, 353, blob.len()] {
            let mut verifier = BatchVerifier::new(&batch.header, blob);
            for end in (stride..blob.len()).step_by(stride) {
                verifier.verify_until(end).unwrap();
            }
            assert_eq!(verifier.finish(), Ok(one_shot), "stride {stride}");
        }

        let mut flipped = blob.to_vec();
        flipped[frames[0].len() + BATCH_MESSAGE_HEADER_SIZE + 100] ^= 0xFF;
        for stride in [1, 64, flipped.len()] {
            let mut verifier = BatchVerifier::new(&batch.header, &flipped);
            let failed = (stride..=flipped.len())
                .step_by(stride)
                .find_map(|end| verifier.verify_until(end).err());
            assert!(
                matches!(
                    failed,
                    Some(WireError::InvalidMessageChecksum { offset: 1, .. })
                ),
                "stride {stride}: {failed:?}"
            );
        }
        let short = &blob[..blob.len() - 1];
        assert!(matches!(
            BatchVerifier::new(&batch.header, short).finish(),
            Err(WireError::Validation(_) | WireError::InvalidMessageChecksum { .. })
        ));
    }

    #[test]
    fn decode_rejects_flipped_body_byte() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        assert!(matches!(
            decode_batch_slice(&bytes),
            Err(WireError::InvalidMessageChecksum { .. })
        ));
    }

    #[test]
    fn decode_rejects_flipped_batch_checksum() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[BATCH_CHECKSUM_OFFSET] ^= 0xFF;
        assert!(matches!(
            decode_batch_slice(&bytes),
            Err(WireError::InvalidBatchChecksum { .. })
        ));
    }

    #[test]
    fn layout_only_accepts_zero_checksums() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[BATCH_CHECKSUM_OFFSET..BATCH_CHECKSUM_OFFSET + 8].fill(0);
        let batch = decode_batch_slice_with(&bytes, BatchIntegrity::LayoutOnly).unwrap();
        assert_eq!(batch.message_count(), 1);
    }

    #[test]
    fn decode_rejects_miscounted_batch() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[BATCH_MESSAGE_COUNT_OFFSET..BATCH_MESSAGE_COUNT_OFFSET + 4]
            .copy_from_slice(&2u32.to_le_bytes());
        assert!(decode_batch_slice_with(&bytes, BatchIntegrity::LayoutOnly).is_err());
    }

    /// Each row breaks one tiling rule and keeps a matching batch checksum,
    /// so only the tiling check can refuse it.
    #[test]
    fn given_frames_that_do_not_tile_the_message_count_when_verifying_should_refuse() {
        let single = frame(1, 0, 0, b"payload");
        let mut trailing = single.clone();
        trailing.extend_from_slice(&[0; 10]);
        for (blob, message_count, broken) in [
            (&single, 2, "one frame short of the count"),
            (&trailing, 1, "bytes past the last frame"),
        ] {
            assert!(
                matches!(
                    decode_batch_slice(&stamped_batch(blob, message_count)),
                    Err(WireError::Validation(_))
                ),
                "{broken}"
            );
        }
    }

    #[test]
    fn given_a_header_only_batch_length_when_decoding_should_accept_it_and_refuse_one_byte_less() {
        let mut bytes = vec![0u8; BATCH_HEADER_SIZE];
        BatchHeader::new(7, 1_000, 256, 0).encode_into(&mut bytes);
        assert_eq!(
            BatchHeader::decode(&bytes).map(|header| header.batch_length),
            Ok(256)
        );

        BatchHeader::new(7, 1_000, 255, 0).encode_into(&mut bytes);
        assert!(matches!(
            BatchHeader::decode(&bytes),
            Err(WireError::Validation(_))
        ));
    }

    // On a 64-bit target the length fits a `usize` and the body is too short. On a 32-bit
    // target the blob length fits while the batch length does not, the case where
    // `total_size` panics. Run it there with `cargo miri test --target i686-unknown-linux-gnu`.
    #[test]
    fn decode_rejects_batch_length_beyond_32_bit_address_space() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        let batch_length = u64::from(u32::MAX) + 1;
        let mut header = BatchHeader::decode(&bytes).unwrap();
        header.batch_length = batch_length;
        header.encode_into(&mut bytes[..BATCH_HEADER_SIZE]);

        let result = decode_batch_slice_with(&bytes, BatchIntegrity::LayoutOnly);

        if usize::try_from(batch_length).is_ok() {
            assert!(matches!(result, Err(WireError::UnexpectedEof { .. })));
        } else {
            assert!(matches!(result, Err(WireError::Validation(_))));
        }
    }

    #[test]
    fn decode_rejects_truncated_batch() {
        let bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        assert!(decode_batch_slice(&bytes[..bytes.len() - 1]).is_err());
    }

    #[test]
    fn decode_rejects_nonzero_reserved() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[BATCH_HEADER_SIZE + 40] = 1;
        assert!(decode_batch_slice_with(&bytes, BatchIntegrity::LayoutOnly).is_err());
    }

    #[test]
    fn decode_rejects_nonzero_header_reserved() {
        let mut bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[BATCH_RESERVED_OFFSET] = 1;
        assert!(matches!(
            BatchHeader::decode(&bytes),
            Err(WireError::Validation(_))
        ));
        bytes[BATCH_RESERVED_OFFSET] = 0;
        bytes[BATCH_HEADER_SIZE - 1] = 1;
        assert!(BatchHeader::decode(&bytes).is_err());
    }

    fn producer() -> BatchProducer {
        BatchProducer::new(4_000, 3, 17).unwrap()
    }

    fn producer_batch_bytes(frames: &[Vec<u8>]) -> Vec<u8> {
        let mut bytes = batch_bytes(frames);
        let mut header = BatchHeader::decode(&bytes).unwrap();
        header.producer = Some(producer());
        header.batch_checksum = calculate_batch_checksum(&header, &bytes[BATCH_HEADER_SIZE..]);
        header.encode_into(&mut bytes[..BATCH_HEADER_SIZE]);
        bytes
    }

    #[test]
    fn given_a_producer_when_round_tripping_should_keep_it_and_verify() {
        let bytes = producer_batch_bytes(&[frame(1, 0, 0, b"payload")]);

        let batch = decode_batch_slice(&bytes).unwrap();

        assert_eq!(batch.header.producer, Some(producer()));
        assert_eq!(bytes[BATCH_PRODUCER_OFFSET], PRODUCER_PRESENT);
    }

    #[test]
    fn given_no_producer_when_checksumming_should_match_the_earlier_format() {
        let bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        let header = BatchHeader::decode(&bytes).unwrap();
        let mut hasher = header_fields_hasher(&header);
        hasher.write(&bytes[BATCH_HEADER_SIZE..BATCH_HEADER_SIZE + 8]);

        assert_eq!(header.batch_checksum, hasher.finish());
    }

    #[test]
    fn given_a_batch_that_is_not_linked_when_encoding_should_write_no_mark_and_keep_its_checksum() {
        for bytes in [
            batch_bytes(&[frame(1, 0, 0, b"payload")]),
            producer_batch_bytes(&[frame(1, 0, 0, b"payload")]),
        ] {
            let header = BatchHeader::decode(&bytes).unwrap();
            assert_eq!(header.linked, None);
            assert_eq!(bytes[BATCH_PRODUCER_OFFSET] & LINKED_FLAGS, 0);
            assert!(
                bytes[BATCH_RESERVED_OFFSET..BATCH_HEADER_SIZE]
                    .iter()
                    .all(|&byte| byte == 0)
            );
            let mut encoded = vec![0u8; BATCH_HEADER_SIZE];
            header.encode_into(&mut encoded);
            assert_eq!(encoded, bytes[..BATCH_HEADER_SIZE]);
            assert_eq!(header.unlinked(&bytes[BATCH_HEADER_SIZE..]), header);
        }
    }

    #[test]
    fn given_a_linked_batch_when_checksumming_should_hash_the_mark_after_the_header_fields() {
        let bytes = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        let mut header = BatchHeader::decode(&bytes).unwrap();
        header.base_offset = 40;
        let message_checksum = &bytes[BATCH_HEADER_SIZE..BATCH_HEADER_SIZE + 8];
        for (linked, mark) in [
            (LinkedStart::Next, vec![BATCH_LINKED]),
            (
                LinkedStart::AfterGap { gap_start: 12 },
                [&[LINKED_FLAGS][..], &12u64.to_le_bytes()].concat(),
            ),
        ] {
            header.linked = Some(linked);
            let mut expected = header_fields_hasher(&header);
            expected.write(&mark);
            expected.write(message_checksum);

            assert_eq!(
                header.checksum_for_blob(&bytes[BATCH_HEADER_SIZE..]),
                expected.finish(),
                "{linked:?}"
            );
        }
    }

    #[test]
    fn given_a_changed_producer_field_when_verifying_should_refuse_the_batch() {
        let mut bytes = producer_batch_bytes(&[frame(1, 0, 0, b"payload")]);
        bytes[PRODUCER_SEQUENCE_OFFSET] ^= 1;
        assert!(matches!(
            decode_batch_slice(&bytes),
            Err(WireError::InvalidBatchChecksum { .. })
        ));

        let mut cleared = producer_batch_bytes(&[frame(1, 0, 0, b"payload")]);
        cleared[BATCH_PRODUCER_OFFSET..BATCH_RESERVED_OFFSET].fill(0);
        assert!(matches!(
            decode_batch_slice(&cleared),
            Err(WireError::InvalidBatchChecksum { .. })
        ));
    }

    #[test]
    fn given_a_malformed_producer_section_when_decoding_should_refuse_it() {
        let valid = producer_batch_bytes(&[frame(1, 0, 0, b"payload")]);
        let mutations: [(usize, u8); 6] = [
            (BATCH_PRODUCER_OFFSET, 2),
            (BATCH_PRODUCER_OFFSET, 3),
            (BATCH_PRODUCER_OFFSET + 1, 1),
            (PRODUCER_EPOCH_OFFSET + 2, 1),
            (PRODUCER_ID_OFFSET + 7, 0x80),
            (PRODUCER_SEQUENCE_OFFSET + 3, 0x80),
        ];
        for (offset, value) in mutations {
            let mut bytes = valid.clone();
            bytes[offset] = value;
            assert!(
                matches!(BatchHeader::decode(&bytes), Err(WireError::Validation(_))),
                "byte {offset} = {value:#x} must be refused"
            );
        }

        let mut absent = batch_bytes(&[frame(1, 0, 0, b"payload")]);
        absent[PRODUCER_ID_OFFSET] = 1;
        assert!(BatchHeader::decode(&absent).is_err());
    }

    #[test]
    fn given_fields_above_their_maximum_when_building_a_producer_should_refuse() {
        assert!(BatchProducer::new(BatchProducer::PRODUCER_ID_MAX + 1, 0, 0).is_none());
        assert!(BatchProducer::new(0, BatchProducer::EPOCH_MAX + 1, 0).is_none());
        assert!(BatchProducer::new(0, 0, BatchProducer::SEQUENCE_MAX + 1).is_none());
        assert!(
            BatchProducer::new(
                BatchProducer::PRODUCER_ID_MAX,
                BatchProducer::EPOCH_MAX,
                BatchProducer::SEQUENCE_MAX,
            )
            .is_some()
        );
    }

    /// Stretches that end inside a frame, and a last frame cut short, give
    /// the checksum of one pass, which the verifying decode recomputes by a
    /// walk of its own.
    #[test]
    fn given_a_blob_taken_in_stretches_when_checksumming_should_give_the_one_pass_checksum() {
        let frames: Vec<_> = (0..40_u8)
            .map(|index| {
                let payload = vec![index; 3 * usize::from(index)];
                frame(u128::from(index), u32::from(index), 0, &payload)
            })
            .collect();
        let bytes = batch_bytes(&frames);
        let batch = decode_batch_slice(&bytes).unwrap();
        let (header, blob) = (batch.header, batch.blob());
        let cut = &blob[..blob.len() - 5];
        let blobs = [
            (blob, verify_and_recompute_batch_checksum(&batch).unwrap()),
            (cut, calculate_batch_checksum(&header, cut)),
        ];
        for stretch in [1, 7, BATCH_MESSAGE_HEADER_SIZE, 100, blob.len()] {
            for (stretched, one_pass) in blobs {
                let mut checksum = BatchChecksum::new(&header, stretched);
                let mut end = 0;
                while end < stretched.len() {
                    end = (end + stretch).min(stretched.len());
                    checksum.take_until(end);
                }

                assert_eq!(checksum.finish(), one_pass, "stretches of {stretch}");
            }
        }
    }

    /// A stretch takes the frames that start before its end, so a frame that
    /// starts at the end waits for the next stretch.
    #[test]
    fn given_a_stretch_ending_where_a_frame_starts_when_checksumming_should_leave_that_frame_out() {
        let frames = [frame(1, 0, 0, b"first"), frame(2, 1, 0, b"second")];
        let bytes = batch_bytes(&frames);
        let header = BatchHeader::decode(&bytes).unwrap();
        let mut checksum = BatchChecksum::new(&header, &bytes[BATCH_HEADER_SIZE..]);
        let mut expected = header_fields_hasher(&header);

        checksum.take_until(0);
        assert_eq!(checksum.finish(), expected.finish(), "no frame before 0");

        checksum.take_until(frames[0].len());
        expected.write(&frames[0][..8]);
        assert_eq!(checksum.finish(), expected.finish(), "only the first frame");

        checksum.take_until(frames[0].len() + 1);
        expected.write(&frames[1][..8]);
        assert_eq!(checksum.finish(), expected.finish(), "both frames");
    }

    #[test]
    fn given_a_batch_across_the_sequence_limit_when_computing_its_last_sequence_should_wrap() {
        let producer = BatchProducer::new(1, 0, BatchProducer::SEQUENCE_MAX - 1).unwrap();
        assert_eq!(producer.last_sequence(2), BatchProducer::SEQUENCE_MAX);
        assert_eq!(producer.last_sequence(4), 1);
        assert_eq!(producer.last_sequence(1), BatchProducer::SEQUENCE_MAX - 1);
    }

    #[test]
    fn given_a_producer_when_reading_its_fields_should_return_the_ones_it_was_built_with() {
        let producer = producer();

        assert_eq!(
            (
                producer.producer_id(),
                producer.epoch(),
                producer.base_sequence()
            ),
            (4_000, 3, 17)
        );
    }

    #[test]
    fn given_a_producer_when_moving_to_the_next_batch_should_advance_only_its_sequence() {
        let next = producer().next(5);
        assert_eq!(
            (next.producer_id(), next.epoch(), next.base_sequence()),
            (4_000, 3, 22)
        );

        let last = BatchProducer::new(1, 0, BatchProducer::SEQUENCE_MAX).unwrap();
        assert_eq!(last.next(1).base_sequence(), 0);
    }
}
