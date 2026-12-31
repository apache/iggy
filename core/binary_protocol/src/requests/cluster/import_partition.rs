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

use crate::WireError;
use crate::batch::{
    BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, BatchRef, decode_batch_slice,
};
use crate::codec::{WireDecode, WireEncode, bounded_capacity, read_u8, read_u32_le, read_u64_le};
use bytes::{BufMut, Bytes, BytesMut};
use twox_hash::XxHash3_64;

/// The most messages one request carries.
pub const MAX_IMPORT_REQUEST_MESSAGES: usize = 65_536;
/// The most stored offsets of one kind one request or reply carries.
pub const MAX_IMPORT_OFFSETS: usize = 262_144;

const HEAD_SIZE: usize = 8 + 8 + 4 + 4 + 4 + 1;
const MESSAGES_KIND: u8 = 1;
const OFFSETS_KIND: u8 = 2;
const READ_OFFSETS_KIND: u8 = 3;
const READ_GROUP_COUNTER_KIND: u8 = 4;
const READ_END_KIND: u8 = 5;
const FENCE_KIND: u8 = 6;
const READ_LOCAL_RANGE_KIND: u8 = 7;
const READ_PRODUCERS_KIND: u8 = 8;
const FENCE_WITH_PRODUCERS_KIND: u8 = 9;
/// Space reserved for the producer section in a bounded partition command.
pub const MAX_MIGRATION_PRODUCER_BYTES: usize = 60 * 1024;
const MESSAGE_HEAD_SIZE: usize = BATCH_MESSAGE_HEADER_SIZE;
const OFFSET_SIZE: usize = 4 + 8;

/// `ImportPartition`, code 704: one migration import step for one partition.
///
/// The step is bound to a migration operation and its generation: a write to
/// the closed import, a read to an export or an import. Only root sends it,
/// to the replica that leads the partition.
///
/// ```text
/// [operation_id:8][generation:8][stream_id:4][topic_id:4][partition_id:4][kind:1]
///   1 Messages:         [count:4] native batches totalling count messages
///   2 Offsets:          offsets
///   3 ReadOffsets:      nothing
///   4 ReadGroupCounter: nothing
///   5 ReadEnd:          nothing
///   6 Fence:            [start_offset:8][next_offset:8]
/// batch: [batch header:256] followed by checksummed message frames
/// frame: [message header:48][payload][user_headers]
/// offsets: consumers, groups, external groups
/// table: [count:4] count x [id:4][offset:8]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportPartitionRequest {
    /// The migration operation, export or import.
    pub operation_id: u64,
    /// The generation of the migration.
    pub generation: u64,
    /// The stream id.
    pub stream_id: u32,
    /// The topic id within the stream.
    pub topic_id: u32,
    /// The partition id within the topic.
    pub partition_id: u32,
    /// What the request does.
    pub step: WireImportPartitionStep,
}

/// What one partition step does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireImportPartitionStep {
    /// Kind 1: append messages at the source's offsets, one offset each.
    Messages(WireImportedBatches),
    /// Kind 2: store the source's offsets of consumers and groups.
    Offsets(WireStoredOffsets),
    /// Kind 3: read every stored offset of the partition.
    ReadOffsets,
    /// Kind 4: read the id the next consumer group of the topic takes.
    ReadGroupCounter,
    /// Read the committed end, including a deleted prefix.
    ReadEnd,
    /// Read the addressed replica’s retained range without forwarding to the primary.
    ReadLocalRange,
    /// Read the canonical producer checkpoint section.
    ReadProducers,
    /// Order the last import write before the partition opens.
    Fence {
        /// Producer state at the sealed source position.
        producers: Bytes,
        /// The first retained source offset, equal to the end for an empty range.
        start_offset: u64,
        /// The first client offset after handover.
        next_offset: u64,
    },
}

/// One message as the source stored it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportedMessage<B = Bytes> {
    /// The offset the source assigned.
    pub offset: u64,
    /// The message id.
    pub id: u128,
    /// The time the source stored the message, in microseconds.
    pub timestamp: u64,
    /// The time the producer created the message, in microseconds.
    pub origin_timestamp: u64,
    /// The user headers in wire encoding, empty when there are none.
    pub user_headers: B,
    /// The message body.
    pub payload: B,
}

/// Contiguous native batches with verified frame boundaries and checksums.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireImportedBatches {
    partition_id: u32,
    count: u32,
    bytes: Bytes,
}

impl WireImportedBatches {
    /// Build the native batches for one import request.
    ///
    /// # Errors
    /// Rejects empty or oversized requests, noncontiguous offsets and an unrepresentable next offset.
    pub fn new(partition_id: u32, messages: &[WireImportedMessage]) -> Result<Self, WireError> {
        if messages.is_empty() || messages.len() > MAX_IMPORT_REQUEST_MESSAGES {
            return Err(WireError::Validation(
                "invalid imported message count".into(),
            ));
        }
        let count = u32::try_from(messages.len())
            .map_err(|_| WireError::Validation("invalid imported message count".into()))?;
        let first = messages[0].offset;
        let end = first
            .checked_add(u64::from(count))
            .ok_or_else(|| WireError::Validation("invalid imported message offset".into()))?;
        let mut length = batches(messages).count() * BATCH_HEADER_SIZE;
        for (message, offset) in messages.iter().zip(first..end) {
            if message.offset != offset {
                return Err(WireError::Validation(
                    "invalid imported message offset".into(),
                ));
            }
            if message.payload.len() > crate::MAX_MESSAGE_PAYLOAD_SIZE
                || message.user_headers.len() > crate::MAX_MESSAGE_USER_HEADERS_SIZE
            {
                return Err(WireError::Validation("invalid import frame".into()));
            }
            length += message.encoded_size();
            if HEAD_SIZE + 4 + length > crate::MAX_RECORD_REPLY_SIZE {
                return Err(WireError::Validation(
                    "import request exceeds the record size limit".into(),
                ));
            }
        }
        let mut bytes = BytesMut::with_capacity(length);
        encode_batches(&mut bytes, partition_id, messages);
        Ok(Self {
            partition_id,
            count,
            bytes: bytes.freeze(),
        })
    }

    /// The exact native batch records, including their headers.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The number of messages across all batches.
    #[must_use]
    pub const fn message_count(&self) -> u32 {
        self.count
    }

    /// Walk the verified batches without recomputing checksums.
    pub fn batches(&self) -> impl Iterator<Item = BatchRef<'_>> {
        let mut remaining = self.bytes.as_ref();
        std::iter::from_fn(move || {
            let header = BatchHeader::decode(remaining).ok()?;
            let (batch, rest) = remaining.split_at(header.total_size());
            remaining = rest;
            Some(BatchRef::new(header, &batch[BATCH_HEADER_SIZE..]))
        })
    }

    /// Borrow each message with its original absolute offset and timestamps for resend checks.
    pub fn messages(&self) -> impl Iterator<Item = WireImportedMessage<&[u8]>> {
        self.batches().flat_map(|batch| {
            let header = batch.header;
            batch.iter().map(move |message| WireImportedMessage {
                offset: header.base_offset + u64::from(message.header.offset_delta),
                id: message.header.id,
                timestamp: header.base_timestamp,
                origin_timestamp: header.origin_timestamp
                    + u64::from(message.header.timestamp_delta),
                payload: message.payload,
                user_headers: message.user_headers,
            })
        })
    }

    fn encode(&self, buf: &mut BytesMut, partition_id: u32) {
        buf.put_u32_le(self.count);
        if partition_id == self.partition_id {
            buf.put_slice(&self.bytes);
            return;
        }
        // The enclosing request chooses the partition. Reuse the message frames unchanged.
        for batch in self.batches() {
            let mut header = batch.header;
            header.partition_id = u64::from(partition_id);
            header.batch_checksum = header.checksum_for_blob(batch.blob());
            let start = buf.len();
            buf.resize(start + BATCH_HEADER_SIZE, 0);
            header.encode_into(&mut buf[start..]);
            buf.put_slice(batch.blob());
        }
    }
}

/// The stored offsets of one partition, each table ascending by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WireStoredOffsets {
    /// Offsets of single consumers.
    pub consumers: Vec<WireStoredOffset>,
    /// Offsets of consumer groups.
    pub groups: Vec<WireStoredOffset>,
    /// Offsets of external consumer groups, including the Kafka gateway.
    pub external_groups: Vec<WireStoredOffset>,
}

/// One stored offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WireStoredOffset {
    /// The consumer or group id.
    pub id: u32,
    /// The stored offset.
    pub offset: u64,
}

/// The reply to an [`ImportPartitionRequest`]. Replies reuse their request
/// kinds. A fence returns the resulting end with the same tag as a read of the end.
///
/// ```text
/// [kind:1] then
///   1 Appended:  [next_offset:8][appended:4]
///   2 Installed:    [stored:4]
///   3 Offsets:      offsets
///   4 GroupCounter: [next_consumer_group_id:8]
///   5 End:          [start_offset:8][next_offset:8][deleted_up_to_offset:8]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportPartitionResponse {
    /// A canonical producer checkpoint section.
    Producers(Bytes),
    /// The messages are in the log, which continues at `next_offset`.
    Appended {
        /// The offset the next message takes.
        next_offset: u64,
        /// How many of the request's messages this request appended. Zero
        /// for an exact resend.
        appended: u32,
    },
    /// The offsets are stored.
    Installed {
        /// How many offsets the request stored.
        stored: u32,
    },
    /// Every stored offset of the partition.
    Offsets(WireStoredOffsets),
    /// The end of the source log or the accepted fence.
    End {
        /// The first offset the source retained after committed deletes.
        start_offset: u64,
        /// The first offset after the transferred log.
        next_offset: u64,
        /// The inclusive committed delete watermark, or zero when absent.
        deleted_up_to_offset: u64,
    },
    /// The id the next consumer group of the topic takes, above every live
    /// group even after the highest one was deleted.
    GroupCounter {
        /// The id.
        next_consumer_group_id: u64,
    },
}

impl WireStoredOffsets {
    const fn encoded_size(&self) -> usize {
        12 + (self.consumers.len() + self.groups.len() + self.external_groups.len()) * OFFSET_SIZE
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "each table holds at most `MAX_IMPORT_OFFSETS` entries"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        for table in [&self.consumers, &self.groups, &self.external_groups] {
            buf.put_u32_le(table.len() as u32);
            for entry in table {
                buf.put_u32_le(entry.id);
                buf.put_u64_le(entry.offset);
            }
        }
    }

    fn decode(buf: &[u8], start: usize) -> Result<(Self, usize), WireError> {
        let mut offset = start;
        let mut tables = [Vec::new(), Vec::new(), Vec::new()];
        for table in &mut tables {
            let count = read_u32_le(buf, offset)? as usize;
            if count > MAX_IMPORT_OFFSETS {
                return Err(WireError::Validation("too many imported offsets".into()));
            }
            offset += 4;
            table.reserve(bounded_capacity(
                count,
                buf.len().saturating_sub(offset),
                OFFSET_SIZE,
            ));
            for _ in 0..count {
                let id = read_u32_le(buf, offset)?;
                if table
                    .last()
                    .is_some_and(|entry: &WireStoredOffset| entry.id >= id)
                {
                    return Err(WireError::Validation(
                        "imported offset ids must increase".into(),
                    ));
                }
                table.push(WireStoredOffset {
                    id,
                    offset: read_u64_le(buf, offset + 4)?,
                });
                offset += OFFSET_SIZE;
            }
        }
        let [consumers, groups, external_groups] = tables;
        Ok((
            Self {
                consumers,
                groups,
                external_groups,
            },
            offset - start,
        ))
    }
}

impl WireImportedMessage {
    const fn encoded_size(&self) -> usize {
        MESSAGE_HEAD_SIZE + self.user_headers.len() + self.payload.len()
    }
}

fn batches(
    mut messages: &[WireImportedMessage],
) -> impl Iterator<Item = (&[WireImportedMessage], u64)> {
    std::iter::from_fn(move || {
        let first = messages.first()?;
        let mut origin = first.origin_timestamp;
        let mut latest = origin;
        let mut count = 1;
        for message in &messages[1..] {
            let earliest = origin.min(message.origin_timestamp);
            latest = latest.max(message.origin_timestamp);
            if message.timestamp != first.timestamp
                || latest - earliest > u64::from(u32::MAX)
                || first.offset.checked_add(count as u64) != Some(message.offset)
            {
                break;
            }
            origin = earliest;
            count += 1;
        }
        let (batch, rest) = messages.split_at(count);
        messages = rest;
        Some((batch, origin))
    })
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "each count, message length and timestamp delta is bounded by the import frame and batch range"
)]
fn encode_batches(buf: &mut BytesMut, partition_id: u32, messages: &[WireImportedMessage]) {
    for (batch, origin) in batches(messages) {
        let start = buf.len();
        let body = start + BATCH_HEADER_SIZE;
        buf.resize(body, 0);
        for (index, message) in batch.iter().enumerate() {
            let frame = buf.len();
            buf.put_u64_le(0);
            buf.put_u128_le(message.id);
            buf.put_u32_le(index as u32);
            buf.put_u32_le((message.origin_timestamp - origin) as u32);
            buf.put_u32_le(message.user_headers.len() as u32);
            buf.put_u32_le(message.payload.len() as u32);
            buf.put_u64_le(0);
            buf.put_slice(&message.payload);
            buf.put_slice(&message.user_headers);
            let checksum = XxHash3_64::oneshot(&buf[frame + 8..]);
            buf[frame..frame + 8].copy_from_slice(&checksum.to_le_bytes());
        }
        let mut header = BatchHeader::new(
            u64::from(partition_id),
            origin,
            (buf.len() - start) as u64,
            batch.len() as u32,
        );
        header.base_offset = batch[0].offset;
        header.base_timestamp = batch[0].timestamp;
        header.batch_checksum = header.checksum_for_blob(&buf[body..]);
        header.encode_into(&mut buf[start..body]);
    }
}

impl WireEncode for ImportPartitionRequest {
    fn encoded_size(&self) -> usize {
        HEAD_SIZE
            + match &self.step {
                WireImportPartitionStep::Messages(messages) => 4 + messages.bytes.len(),
                WireImportPartitionStep::Offsets(offsets) => offsets.encoded_size(),
                WireImportPartitionStep::Fence { producers, .. } => 16 + producers.len(),
                WireImportPartitionStep::ReadProducers
                | WireImportPartitionStep::ReadLocalRange
                | WireImportPartitionStep::ReadEnd
                | WireImportPartitionStep::ReadOffsets
                | WireImportPartitionStep::ReadGroupCounter => 0,
            }
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u64_le(self.operation_id);
        buf.put_u64_le(self.generation);
        buf.put_u32_le(self.stream_id);
        buf.put_u32_le(self.topic_id);
        buf.put_u32_le(self.partition_id);
        match &self.step {
            WireImportPartitionStep::Messages(messages) => {
                buf.put_u8(MESSAGES_KIND);
                messages.encode(buf, self.partition_id);
            }
            WireImportPartitionStep::Offsets(offsets) => {
                buf.put_u8(OFFSETS_KIND);
                offsets.encode(buf);
            }
            WireImportPartitionStep::ReadProducers => buf.put_u8(READ_PRODUCERS_KIND),
            WireImportPartitionStep::ReadLocalRange => buf.put_u8(READ_LOCAL_RANGE_KIND),
            WireImportPartitionStep::ReadEnd => buf.put_u8(READ_END_KIND),
            WireImportPartitionStep::Fence {
                start_offset,
                next_offset,
                producers,
            } => {
                buf.put_u8(if producers.is_empty() {
                    FENCE_KIND
                } else {
                    FENCE_WITH_PRODUCERS_KIND
                });
                buf.put_u64_le(*start_offset);
                buf.put_u64_le(*next_offset);
                buf.extend_from_slice(producers);
            }
            WireImportPartitionStep::ReadOffsets => buf.put_u8(READ_OFFSETS_KIND),
            WireImportPartitionStep::ReadGroupCounter => buf.put_u8(READ_GROUP_COUNTER_KIND),
        }
    }
}

impl WireDecode for ImportPartitionRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Self::decode_frame(buf, || Bytes::copy_from_slice(buf)).map(|request| (request, buf.len()))
    }
}

impl ImportPartitionRequest {
    /// Decode one complete request, sharing its frame with message payloads and headers.
    ///
    /// # Errors
    ///
    /// Returns a wire error for invalid, truncated or trailing bytes.
    pub fn decode_bytes(frame: &Bytes) -> Result<Self, WireError> {
        Self::decode_frame(frame, || frame.clone())
    }

    fn decode_frame(buf: &[u8], messages: impl FnOnce() -> Bytes) -> Result<Self, WireError> {
        if buf.len() > crate::MAX_RECORD_REPLY_SIZE {
            return Err(WireError::Validation(
                "import request exceeds the record size limit".into(),
            ));
        }
        let kind = read_u8(buf, HEAD_SIZE - 1)?;
        let (step, consumed) = match kind {
            MESSAGES_KIND => decode_messages(buf, messages, read_u32_le(buf, 24)?)?,
            OFFSETS_KIND => {
                let (offsets, size) = WireStoredOffsets::decode(buf, HEAD_SIZE)?;
                (WireImportPartitionStep::Offsets(offsets), size)
            }
            READ_END_KIND => (WireImportPartitionStep::ReadEnd, 0),
            READ_LOCAL_RANGE_KIND => (WireImportPartitionStep::ReadLocalRange, 0),
            READ_PRODUCERS_KIND => (WireImportPartitionStep::ReadProducers, 0),
            FENCE_KIND | FENCE_WITH_PRODUCERS_KIND => {
                let (start_offset, next_offset) = decode_range(buf, HEAD_SIZE)?;
                let producers = if kind == FENCE_WITH_PRODUCERS_KIND {
                    let bytes = &buf[HEAD_SIZE + 16..];
                    if bytes.is_empty() || bytes.len() > MAX_MIGRATION_PRODUCER_BYTES {
                        return Err(WireError::Validation(
                            "invalid migration producer section length".into(),
                        ));
                    }
                    Bytes::copy_from_slice(bytes)
                } else {
                    Bytes::new()
                };
                let length = 16 + producers.len();
                (
                    WireImportPartitionStep::Fence {
                        start_offset,
                        next_offset,
                        producers,
                    },
                    length,
                )
            }
            READ_OFFSETS_KIND => (WireImportPartitionStep::ReadOffsets, 0),
            READ_GROUP_COUNTER_KIND => (WireImportPartitionStep::ReadGroupCounter, 0),
            value => {
                return Err(WireError::UnknownDiscriminant {
                    type_name: "WireImportPartitionStep",
                    value,
                    offset: HEAD_SIZE - 1,
                });
            }
        };
        if HEAD_SIZE + consumed != buf.len() {
            return Err(WireError::Validation(
                "trailing import partition bytes".into(),
            ));
        }
        Ok(Self {
            operation_id: read_u64_le(buf, 0)?,
            generation: read_u64_le(buf, 8)?,
            stream_id: read_u32_le(buf, 16)?,
            topic_id: read_u32_le(buf, 20)?,
            partition_id: read_u32_le(buf, 24)?,
            step,
        })
    }
}

fn decode_range(buf: &[u8], at: usize) -> Result<(u64, u64), WireError> {
    let start = read_u64_le(buf, at)?;
    let end = read_u64_le(buf, at + 8)?;
    if start > end {
        return Err(WireError::Validation("retained range is inverted".into()));
    }
    Ok((start, end))
}

impl WireEncode for ImportPartitionResponse {
    fn encoded_size(&self) -> usize {
        1 + match self {
            Self::Appended { .. } => 8 + 4,
            Self::Installed { .. } => 4,
            Self::Producers(bytes) => bytes.len(),
            Self::Offsets(offsets) => offsets.encoded_size(),
            Self::End { .. } => 24,
            Self::GroupCounter { .. } => 8,
        }
    }

    fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Appended {
                next_offset,
                appended,
            } => {
                buf.put_u8(MESSAGES_KIND);
                buf.put_u64_le(*next_offset);
                buf.put_u32_le(*appended);
            }
            Self::Installed { stored } => {
                buf.put_u8(OFFSETS_KIND);
                buf.put_u32_le(*stored);
            }
            Self::Producers(bytes) => {
                buf.put_u8(READ_PRODUCERS_KIND);
                buf.extend_from_slice(bytes);
            }
            Self::Offsets(offsets) => {
                buf.put_u8(READ_OFFSETS_KIND);
                offsets.encode(buf);
            }
            Self::End {
                start_offset,
                next_offset,
                deleted_up_to_offset,
            } => {
                buf.put_u8(READ_END_KIND);
                buf.put_u64_le(*start_offset);
                buf.put_u64_le(*next_offset);
                buf.put_u64_le(*deleted_up_to_offset);
            }
            Self::GroupCounter {
                next_consumer_group_id,
            } => {
                buf.put_u8(READ_GROUP_COUNTER_KIND);
                buf.put_u64_le(*next_consumer_group_id);
            }
        }
    }
}

impl WireDecode for ImportPartitionResponse {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        match read_u8(buf, 0)? {
            READ_PRODUCERS_KIND if buf.len() - 1 <= MAX_MIGRATION_PRODUCER_BYTES => Ok((
                Self::Producers(Bytes::copy_from_slice(&buf[1..])),
                buf.len(),
            )),
            MESSAGES_KIND => Ok((
                Self::Appended {
                    next_offset: read_u64_le(buf, 1)?,
                    appended: read_u32_le(buf, 9)?,
                },
                13,
            )),
            OFFSETS_KIND => Ok((
                Self::Installed {
                    stored: read_u32_le(buf, 1)?,
                },
                5,
            )),
            READ_OFFSETS_KIND => {
                let (offsets, size) = WireStoredOffsets::decode(buf, 1)?;
                Ok((Self::Offsets(offsets), 1 + size))
            }
            READ_END_KIND => {
                let (start_offset, next_offset) = decode_range(buf, 1)?;
                let deleted_up_to_offset = read_u64_le(buf, 17)?;
                if deleted_up_to_offset != 0 && deleted_up_to_offset >= start_offset {
                    return Err(WireError::Validation(
                        "retained range includes deleted offsets".into(),
                    ));
                }
                Ok((
                    Self::End {
                        start_offset,
                        next_offset,
                        deleted_up_to_offset,
                    },
                    25,
                ))
            }
            READ_GROUP_COUNTER_KIND => Ok((
                Self::GroupCounter {
                    next_consumer_group_id: read_u64_le(buf, 1)?,
                },
                9,
            )),
            value => Err(WireError::UnknownDiscriminant {
                type_name: "ImportPartitionResponse",
                value,
                offset: 0,
            }),
        }
    }
}

fn decode_messages(
    buf: &[u8],
    frame: impl FnOnce() -> Bytes,
    partition_id: u32,
) -> Result<(WireImportPartitionStep, usize), WireError> {
    let count = read_u32_le(buf, HEAD_SIZE)?;
    let mut position = HEAD_SIZE + 4;
    if count == 0
        || count as usize > MAX_IMPORT_REQUEST_MESSAGES
        || count as usize > buf.len().saturating_sub(position) / MESSAGE_HEAD_SIZE
    {
        return Err(WireError::Validation(
            "invalid imported message count".into(),
        ));
    }
    let mut remaining = count;
    let mut next = None;
    while remaining > 0 {
        let batch = decode_batch_slice(&buf[position..])?;
        let header = batch.header;
        if header.partition_id != u64::from(partition_id)
            || header.producer.is_some()
            || header.linked.is_some()
            || header.message_count == 0
            || header.message_count > remaining
            || next.is_some_and(|expected| header.base_offset != expected)
        {
            return Err(WireError::Validation("invalid import batch".into()));
        }
        next = Some(
            header
                .base_offset
                .checked_add(u64::from(header.message_count))
                .ok_or_else(|| WireError::Validation("invalid imported message offset".into()))?,
        );
        for (index, message) in batch.iter().enumerate() {
            if message.header.offset_delta as usize != index
                || message.payload.len() > crate::MAX_MESSAGE_PAYLOAD_SIZE
                || message.user_headers.len() > crate::MAX_MESSAGE_USER_HEADERS_SIZE
            {
                return Err(WireError::Validation("invalid import frame".into()));
            }
            if header
                .origin_timestamp
                .checked_add(u64::from(message.header.timestamp_delta))
                .is_none()
            {
                return Err(WireError::Validation("invalid import timestamp".into()));
            }
        }
        remaining -= header.message_count;
        position += header.total_size();
    }
    if position != buf.len() {
        return Err(WireError::Validation(
            "trailing import partition bytes".into(),
        ));
    }
    let batches = WireImportedBatches {
        partition_id,
        count,
        bytes: frame().slice(HEAD_SIZE + 4..position),
    };
    Ok((
        WireImportPartitionStep::Messages(batches),
        position - HEAD_SIZE,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_every_step_when_round_tripping_should_decode_what_was_encoded() {
        for request in requests() {
            let bytes = request.to_bytes();

            assert_eq!(bytes.len(), request.encoded_size());
            assert_eq!(ImportPartitionRequest::decode_from(&bytes), Ok(request));
        }
    }

    #[test]
    fn given_an_owned_frame_when_decoding_should_share_the_payload_and_preserve_zero_ids() {
        let request = requests().remove(0);
        let frame = request.to_bytes();
        let decoded = ImportPartitionRequest::decode_bytes(&frame).unwrap();
        assert_eq!(decoded, request);
        let WireImportPartitionStep::Messages(messages) = decoded.step else {
            panic!("expected messages");
        };
        let second = messages.messages().nth(1).unwrap();
        assert_eq!(second.id, 0);
        assert!(frame.as_ptr_range().contains(&second.payload.as_ptr()));
        assert!(frame.as_ptr_range().contains(&second.user_headers.as_ptr()));
        assert_eq!(
            messages.as_bytes().as_ptr(),
            frame[HEAD_SIZE + 4..].as_ptr()
        );
    }

    #[test]
    fn given_adjacent_batches_when_reencoding_should_keep_exact_verified_records() {
        let messages = messages();
        let mut frame = BytesMut::from(&requests()[0].to_bytes()[..HEAD_SIZE + 4]);
        for message in &messages {
            encode_batches(&mut frame, 1, std::slice::from_ref(message));
        }
        let frame = frame.freeze();
        let mut decoded = ImportPartitionRequest::decode_bytes(&frame).unwrap();
        let WireImportPartitionStep::Messages(verified) = &decoded.step else {
            panic!("expected messages");
        };
        assert_eq!(verified.message_count(), 2);
        assert_eq!(verified.batches().count(), 2);
        assert_eq!(decoded.to_bytes(), frame);
        assert_eq!(verified.as_bytes(), &frame[HEAD_SIZE + 4..]);
        let original: Vec<_> = verified.batches().map(|batch| batch.blob()).collect();
        decoded.partition_id = 7;
        let retargeted = ImportPartitionRequest::decode_from(&decoded.to_bytes()).unwrap();
        let WireImportPartitionStep::Messages(batches) = retargeted.step else {
            panic!("expected messages");
        };
        assert!(
            batches
                .batches()
                .all(|batch| batch.header.partition_id == 7)
        );
        assert!(batches.batches().map(|batch| batch.blob()).eq(original));
    }

    #[test]
    fn given_a_corrupt_native_batch_when_importing_should_refuse_the_message() {
        let mut encoded = requests().remove(0).to_bytes().to_vec();
        encoded[HEAD_SIZE + 4 + BATCH_HEADER_SIZE + BATCH_MESSAGE_HEADER_SIZE] ^= 1;
        assert!(matches!(
            ImportPartitionRequest::decode_from(&encoded),
            Err(WireError::InvalidMessageChecksum { .. })
        ));
    }

    #[test]
    fn given_distinct_batch_times_when_importing_should_preserve_each_timestamp() {
        let mut messages = messages();
        messages[1].timestamp += 1;
        messages[1].origin_timestamp = u64::MAX;
        let mut input = requests().remove(0);
        input.step =
            WireImportPartitionStep::Messages(WireImportedBatches::new(1, &messages).unwrap());
        let encoded = input.to_bytes();
        assert_eq!(encoded.len(), input.encoded_size());
        let decoded = ImportPartitionRequest::decode_bytes(&encoded).unwrap();
        assert_eq!(decoded, input);
        let WireImportPartitionStep::Messages(batches) = decoded.step else {
            panic!("expected messages");
        };
        let mut checked = batches.messages();
        for message in &messages {
            let from_wire = checked.next().unwrap();
            assert_eq!(from_wire.offset, message.offset);
            assert_eq!(from_wire.timestamp, message.timestamp);
            assert_eq!(from_wire.origin_timestamp, message.origin_timestamp);
            assert_eq!(from_wire.id, message.id);
            assert_eq!(from_wire.payload, message.payload.as_ref());
            assert_eq!(from_wire.user_headers, message.user_headers.as_ref());
        }
        assert_eq!(checked.next(), None);
    }

    #[test]
    fn given_the_configured_offset_ceiling_when_reading_all_tables_should_fit_the_reply() {
        const { assert!(13 + 3 * MAX_IMPORT_OFFSETS * OFFSET_SIZE < crate::MAX_RECORD_REPLY_SIZE) }
        let count = if cfg!(miri) { 4 } else { MAX_IMPORT_OFFSETS };
        let full: Vec<_> = (0..u32::try_from(count).unwrap())
            .map(|id| WireStoredOffset {
                id,
                offset: u64::from(id),
            })
            .collect();
        let reply = ImportPartitionResponse::Offsets(WireStoredOffsets {
            consumers: full.clone(),
            groups: full.clone(),
            external_groups: full,
        });
        assert_eq!(reply.encoded_size(), 13 + 3 * count * OFFSET_SIZE);
        assert!(reply.encoded_size() < crate::MAX_RECORD_REPLY_SIZE);
        assert_eq!(
            ImportPartitionResponse::decode_from(&reply.to_bytes()),
            Ok(reply)
        );
    }

    #[test]
    fn given_a_request_cut_short_when_decoding_should_refuse_it() {
        for request in requests() {
            let bytes = request.to_bytes();
            for length in [0, HEAD_SIZE - 1, bytes.len() - 1] {
                assert!(
                    ImportPartitionRequest::decode_from(&bytes[..length]).is_err(),
                    "{length} of {} bytes",
                    bytes.len()
                );
            }
        }
    }

    #[test]
    fn given_a_retained_range_when_decoding_should_reject_inversion_or_deleted_records() {
        let inverted = ImportPartitionRequest {
            step: WireImportPartitionStep::Fence {
                producers: Bytes::new(),
                start_offset: 7,
                next_offset: 6,
            },
            ..requests().remove(0)
        };
        assert!(ImportPartitionRequest::decode_from(&inverted.to_bytes()).is_err());
        for (start_offset, next_offset, deleted_up_to_offset, accepted) in [
            (0, 0, 0, true),
            (7, 7, 6, true),
            (7, 6, 0, false),
            (7, 9, 7, false),
        ] {
            let response = ImportPartitionResponse::End {
                start_offset,
                next_offset,
                deleted_up_to_offset,
            };
            let encoded = response.to_bytes();
            assert_eq!(encoded.len(), 25);
            assert_eq!(
                ImportPartitionResponse::decode_from(&encoded).is_ok(),
                accepted
            );
        }
    }

    #[test]
    fn given_every_reply_when_round_tripping_should_decode_what_was_encoded() {
        let replies = [
            ImportPartitionResponse::Appended {
                next_offset: 120,
                appended: 20,
            },
            ImportPartitionResponse::Installed { stored: 3 },
            ImportPartitionResponse::End {
                start_offset: 41,
                next_offset: u64::MAX,
                deleted_up_to_offset: 40,
            },
            ImportPartitionResponse::Offsets(offsets()),
            ImportPartitionResponse::Offsets(WireStoredOffsets::default()),
            ImportPartitionResponse::GroupCounter {
                next_consumer_group_id: 3,
            },
        ];
        for reply in replies {
            let bytes = reply.to_bytes();

            assert_eq!(bytes.len(), reply.encoded_size());
            assert_eq!(ImportPartitionResponse::decode_from(&bytes), Ok(reply));
        }
    }

    #[test]
    fn given_an_unknown_kind_when_decoding_should_refuse_it() {
        let mut bytes = requests()[0].to_bytes().to_vec();
        bytes[HEAD_SIZE - 1] = 10;

        assert!(matches!(
            ImportPartitionRequest::decode_from(&bytes),
            Err(WireError::UnknownDiscriminant { value: 10, .. })
        ));
    }

    #[test]
    fn given_a_noncontiguous_or_invalid_batch_when_decoding_should_refuse_it() {
        for offset in [42, 40, u64::MAX] {
            let mut messages = messages();
            messages[1].offset = offset;
            assert!(WireImportedBatches::new(1, &messages).is_err());
            let mut frame = BytesMut::from(&requests()[0].to_bytes()[..HEAD_SIZE + 4]);
            encode_batches(&mut frame, 1, &messages);
            assert!(
                ImportPartitionRequest::decode_frame(&frame, || panic!("copied invalid frame"))
                    .is_err()
            );
        }
        for count in [0, u32::MAX] {
            let mut bytes = requests()[0].to_bytes().to_vec();
            bytes[HEAD_SIZE..HEAD_SIZE + 4].copy_from_slice(&count.to_le_bytes());
            assert!(
                ImportPartitionRequest::decode_frame(&bytes, || panic!("copied invalid frame"))
                    .is_err()
            );
        }
    }

    #[test]
    fn given_invalid_import_boundaries_when_decoding_should_reject_before_retaining_the_frame() {
        let start = HEAD_SIZE + 4;
        let frame = requests()[0].to_bytes();
        let reject = |bytes: &[u8]| {
            assert!(
                ImportPartitionRequest::decode_frame(bytes, || panic!("retained invalid frame"))
                    .is_err()
            );
        };
        let mut mismatched = frame.to_vec();
        mismatched[24..28].copy_from_slice(&2_u32.to_le_bytes());
        reject(&mismatched);
        let mut trailing = frame.to_vec();
        trailing.push(0);
        reject(&trailing);
        let mut overflow = frame.to_vec();
        let mut header = BatchHeader::decode(&overflow[start..]).unwrap();
        header.origin_timestamp = u64::MAX;
        header.batch_checksum = header.checksum_for_blob(&overflow[start + BATCH_HEADER_SIZE..]);
        header.encode_into(&mut overflow[start..]);
        reject(&overflow);
        let mut messages = messages();
        messages[0].offset = u64::MAX - 1;
        messages[1].offset = u64::MAX;
        let mut invalid = BytesMut::from(&frame[..start]);
        encode_batches(&mut invalid, 1, &messages);
        reject(&invalid);
        assert!(WireImportedBatches::new(1, &messages).is_err());
        assert!(WireImportedBatches::new(1, &[]).is_err());
    }

    #[test]
    fn given_repeated_or_unordered_offsets_when_decoding_should_refuse_each_table() {
        for id in [0, 1] {
            let mut held = offsets();
            held.consumers[1].id = id;
            for table in [
                held.clone(),
                WireStoredOffsets {
                    groups: held.consumers.clone(),
                    ..Default::default()
                },
                WireStoredOffsets {
                    external_groups: held.consumers.clone(),
                    ..Default::default()
                },
            ] {
                let mut input = requests().remove(1);
                input.step = WireImportPartitionStep::Offsets(table.clone());
                assert!(ImportPartitionRequest::decode_from(&input.to_bytes()).is_err());
                let reply = ImportPartitionResponse::Offsets(table);
                assert!(ImportPartitionResponse::decode_from(&reply.to_bytes()).is_err());
            }
        }
    }

    #[test]
    fn given_independent_offset_tables_when_decoding_should_enforce_each_limit() {
        for index in 0..3 {
            for count in [
                MAX_IMPORT_OFFSETS - 1,
                MAX_IMPORT_OFFSETS,
                MAX_IMPORT_OFFSETS + 1,
            ] {
                let mut header = BytesMut::zeroed(index * 4);
                header.put_u32_le(u32::try_from(count).unwrap());
                let result = WireStoredOffsets::decode(&header, 0);
                if count > MAX_IMPORT_OFFSETS {
                    assert!(matches!(result, Err(WireError::Validation(_))));
                } else {
                    assert!(matches!(result, Err(WireError::UnexpectedEof { .. })));
                }
            }
            let limit = if cfg!(miri) { 4 } else { MAX_IMPORT_OFFSETS };
            for count in [0, limit - 1, limit, limit + 1] {
                let mut offsets = WireStoredOffsets::default();
                let table = [
                    &mut offsets.consumers,
                    &mut offsets.groups,
                    &mut offsets.external_groups,
                ];
                *table[index] = (0..u32::try_from(count).unwrap())
                    .map(|id| WireStoredOffset {
                        id,
                        offset: u64::from(id),
                    })
                    .collect();
                let mut bytes = BytesMut::new();
                offsets.encode(&mut bytes);
                assert_eq!(bytes.len(), 12 + count * OFFSET_SIZE);
                let decoded = WireStoredOffsets::decode(&bytes, 0);
                if count > MAX_IMPORT_OFFSETS {
                    assert!(matches!(decoded, Err(WireError::Validation(_))));
                } else {
                    assert_eq!(decoded, Ok((offsets, bytes.len())));
                }
                let end = index * 4 + 4 + count * OFFSET_SIZE;
                assert!(WireStoredOffsets::decode(&bytes[..end - 1], 0).is_err());
            }
        }
    }

    fn messages() -> [WireImportedMessage; 2] {
        [
            WireImportedMessage {
                offset: 40,
                id: 11,
                timestamp: 1_700_000_000_000_000,
                origin_timestamp: 1_699_999_999_999_000,
                user_headers: Bytes::new(),
                payload: Bytes::from_static(b"first"),
            },
            WireImportedMessage {
                offset: 41,
                id: 0,
                timestamp: 1_700_000_000_000_000,
                origin_timestamp: 1_699_999_999_999_500,
                user_headers: Bytes::from_static(b"\x01\x02\x03"),
                payload: Bytes::from_static(b"second"),
            },
        ]
    }

    fn requests() -> Vec<ImportPartitionRequest> {
        let request = |step| ImportPartitionRequest {
            operation_id: 7,
            generation: 2,
            stream_id: 4,
            topic_id: 9,
            partition_id: 1,
            step,
        };
        vec![
            request(WireImportPartitionStep::Messages(
                WireImportedBatches::new(1, &messages()).unwrap(),
            )),
            request(WireImportPartitionStep::Offsets(offsets())),
            request(WireImportPartitionStep::ReadOffsets),
            request(WireImportPartitionStep::ReadGroupCounter),
            request(WireImportPartitionStep::ReadEnd),
            request(WireImportPartitionStep::Fence {
                producers: Bytes::new(),
                start_offset: 41,
                next_offset: u64::MAX,
            }),
        ]
    }

    fn offsets() -> WireStoredOffsets {
        WireStoredOffsets {
            consumers: vec![
                WireStoredOffset { id: 1, offset: 4 },
                WireStoredOffset { id: 7, offset: 40 },
            ],
            groups: vec![WireStoredOffset { id: 3, offset: 41 }],
            external_groups: vec![WireStoredOffset { id: 3, offset: 38 }],
        }
    }
}
