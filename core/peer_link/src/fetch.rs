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

use crate::error::LinkError;
use crate::transport::ReadHalf;
use iggy_binary_protocol::batch::{
    BATCH_HEADER_SIZE, BatchHeader, BatchIntegrity, BatchRef, calculate_batch_checksum,
    decode_batch_slice_with,
};
use iggy_binary_protocol::consensus::HEADER_SIZE;
use iggy_binary_protocol::requests::messages::fetch_messages::{
    FetchMessagesRequest, FetchMessagesTarget,
};
use iggy_binary_protocol::requests::messages::poll_messages::{
    MAX_DEFERRED_POLL_TIMEOUT_US, MIN_DEFERRED_POLL_REPLY_MARGIN_US,
};
use iggy_binary_protocol::{
    PartitionContext, WireConsumer, WireError, WireIdentifier, WirePollingStrategy,
};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;
use std::net::SocketAddr;
use std::time::Duration;

/// A read of one or more partitions of one topic of the peer cluster.
///
/// The peer answers at once when the targets hold `min_count` messages, and
/// otherwise when they do or when `wait` ends, whichever comes first.
#[derive(Debug, Clone)]
pub struct FetchRequest {
    /// The consumer whose position applies to this read.
    pub consumer: WireConsumer,
    /// The stream holding the topic on the peer.
    pub stream_id: WireIdentifier,
    /// The topic shared by all targets.
    pub topic_id: WireIdentifier,
    /// Zero answers with what the targets hold now.
    pub wait: Duration,
    /// The message count that ends the wait early.
    pub min_count: u32,
    /// Caps the messages of the whole reply.
    pub count: u32,
    /// Caps the bytes of the records of the whole reply.
    pub max_bytes: u32,
    /// Stores the offset of the consumer after the read.
    pub auto_commit: bool,
    /// The peer answers only from metadata that applied this operation. The
    /// link raises it to the newest metadata reply it has seen.
    pub metadata_op: u64,
    /// The partitions to read, in reply order.
    pub targets: Vec<FetchTarget>,
}

/// One partition of a [`FetchRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchTarget {
    /// The partition number within the requested topic.
    pub partition_id: u32,
    /// How the peer selects the first message.
    pub start: FetchStart,
    /// Caps the bytes of the records of this partition, at most the
    /// `max_bytes` of the request.
    pub max_bytes: u32,
    /// The partition history the offsets belong to. `None` reads whatever
    /// history the partition has now. With a value, a partition that was
    /// deleted and created again answers [`LinkError::Fenced`].
    pub incarnation: Option<u64>,
    /// The consumer group owner generation, zero without a group.
    pub owner_generation: u64,
}

/// Where the peer starts a partition read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchStart {
    /// Start at the given offset.
    Offset(u64),
    /// The message after the stored offset of the consumer.
    Next,
    /// From the offset, as the first read of a chain of this session's
    /// reads of the partition on the node that leads it.
    ChainFrom(u64),
    /// The next read of the chain: the node starts it where the read before
    /// it in the chain ended, once that one answered, and not below the
    /// offset. Without a read before it, from the offset. A node that does
    /// not know chains refuses the request.
    ChainAfter(u64),
}

/// What one partition answered. The partitions of a reply come in the order
/// of the targets of the request.
#[derive(Debug)]
pub struct FetchedPartition {
    /// The partition number within the requested topic.
    pub partition_id: u32,
    /// `Err` when this partition was not read. The other fields are then
    /// zero and `batches` is empty.
    pub status: Result<(), LinkError>,
    /// The offset of the last committed message of the partition when the
    /// peer read it.
    pub current_offset: u64,
    /// Where the next fetch of this partition starts.
    pub next_offset: u64,
    /// The number of messages in the returned batch records.
    pub messages_count: u32,
    /// The history the peer read, to pin in the next request.
    pub context: PartitionContext,
    /// Batch records in offset order, including any pieces cut by the read limits.
    pub batches: Vec<FetchedBatch>,
}

impl FetchedPartition {
    /// Whether a limit of the request may have cut the last batch, so that
    /// the next fetch starts with the rest of it.
    ///
    /// The peer reads up to the last committed message and commits whole
    /// batches. A read that reached it therefore ended on a batch boundary.
    /// A read that stopped before it stopped at a limit, and a limit can
    /// fall inside a batch.
    #[must_use]
    pub const fn tail_may_be_cut(&self) -> bool {
        let stopped_early = self.next_offset <= self.current_offset;
        self.status.is_ok() && stopped_early && !self.batches.is_empty()
    }

    /// Whether the read reached the last committed message.
    #[must_use]
    pub const fn reached_end(&self) -> bool {
        self.status.is_ok() && self.next_offset > self.current_offset
    }

    pub(crate) fn failed(partition_id: u32, error: LinkError) -> Self {
        Self {
            partition_id,
            status: Err(error),
            current_offset: 0,
            next_offset: 0,
            messages_count: 0,
            context: PartitionContext::default(),
            batches: Vec::new(),
        }
    }
}

/// What one partition answered, with the node its read went to.
#[derive(Debug)]
pub struct ServedPartition {
    /// The answer.
    pub partition: FetchedPartition,
    /// The client address of the node the read went to, `None` for a read
    /// that the link sent nowhere.
    pub node: Option<SocketAddr>,
}

/// One batch record of a fetch reply in a buffer of its own.
///
/// The buffer starts with [`FetchedBatch::HEADER_ROOM`] zero bytes, then
/// holds the batch as the peer sent it: `[256 B batch header][messages]`. A
/// request header written into the room makes the buffer a partition request
/// without a copy of the batch.
#[derive(Debug)]
pub struct FetchedBatch {
    header: BatchHeader,
    first_offset_delta: u32,
    buffer: Owned<MESSAGE_ALIGN>,
}

impl FetchedBatch {
    /// The bytes in front of the batch in [`Self::into_buffer`].
    pub const HEADER_ROOM: usize = HEADER_SIZE;

    /// Takes a buffer of [`Self::HEADER_ROOM`] bytes and one batch record.
    ///
    /// # Errors
    /// Returns `WireError` when the buffer does not hold exactly one batch
    /// with a valid layout, or holds a batch without messages.
    pub fn from_buffer(buffer: Owned<MESSAGE_ALIGN>) -> Result<Self, WireError> {
        let record = buffer
            .as_slice()
            .get(Self::HEADER_ROOM..)
            .ok_or_else(|| WireError::Validation("batch buffer has no header room".into()))?;
        let batch = decode_batch_slice_with(record, BatchIntegrity::LayoutOnly)?;
        if batch.header.total_size() != record.len() {
            return Err(WireError::Validation(
                "batch buffer holds bytes past its batch".into(),
            ));
        }
        let first = batch
            .iter()
            .next()
            .ok_or_else(|| WireError::Validation("batch holds no message".into()))?;
        Ok(Self {
            header: batch.header,
            first_offset_delta: first.header.offset_delta,
            buffer,
        })
    }

    /// The header as received from the peer, including the original batch base offset.
    #[must_use]
    pub const fn header(&self) -> &BatchHeader {
        &self.header
    }

    /// The offset of the first message in this record.
    #[must_use]
    pub const fn first_offset(&self) -> u64 {
        self.header.base_offset + self.first_offset_delta as u64
    }

    /// The offset after the last message in this record.
    #[must_use]
    pub const fn end_offset(&self) -> u64 {
        self.first_offset() + self.header.message_count as u64
    }

    /// Whether the record starts inside its batch: the read began at an
    /// offset past the first message of the batch, or this record is the rest
    /// of a batch that an earlier reply cut.
    #[must_use]
    pub const fn is_head_cut(&self) -> bool {
        self.first_offset_delta != 0
    }

    /// The batch record without the header room.
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.buffer.as_slice()[Self::HEADER_ROOM..]
    }

    /// The messages of the record.
    #[must_use]
    pub fn batch(&self) -> BatchRef<'_> {
        BatchRef::new(self.header, &self.bytes()[BATCH_HEADER_SIZE..])
    }

    /// Checks the checksum of the batch and of every message.
    ///
    /// # Errors
    /// Returns `WireError` on a mismatch.
    pub fn verify(&self) -> Result<(), WireError> {
        decode_batch_slice_with(self.bytes(), BatchIntegrity::Verify).map(drop)
    }

    /// The buffer: [`Self::HEADER_ROOM`] zero bytes, then the batch record.
    #[must_use]
    pub fn into_buffer(self) -> Owned<MESSAGE_ALIGN> {
        self.buffer
    }

    /// Appends the messages of `rest`, the record that continues this one in
    /// the same batch, and restores the header of the batch they come from.
    ///
    /// The joined record gets a new checksum, so both pieces are checked
    /// first: a damaged header field would otherwise come out signed.
    pub(crate) fn join(self, rest: &Self) -> Result<Self, WireError> {
        self.verify()?;
        rest.verify()?;
        if batch_identity(&self.header) != batch_identity(&rest.header) {
            return Err(WireError::Validation(
                "the pieces of a batch carry different batch headers".into(),
            ));
        }
        let mut header = self.header;
        let mut buffer = self.buffer;
        buffer.extend_from_slice(&rest.bytes()[BATCH_HEADER_SIZE..]);
        let record_len = buffer.as_slice().len() - Self::HEADER_ROOM;
        header.message_count = header
            .message_count
            .checked_add(rest.header.message_count)
            .ok_or_else(|| WireError::Validation("joined batch has too many messages".into()))?;
        header.batch_length = record_len as u64;
        let (head, blob) =
            buffer.as_mut_slice()[Self::HEADER_ROOM..].split_at_mut(BATCH_HEADER_SIZE);
        header.batch_checksum = calculate_batch_checksum(&header, blob);
        header.encode_into(head);
        Self::from_buffer(buffer)
    }

    pub(crate) async fn read(read: &mut ReadHalf, remaining: usize) -> Result<Self, LinkError> {
        if remaining < BATCH_HEADER_SIZE {
            return Err(LinkError::malformed("fetch records end inside a batch"));
        }
        let mut buffer = Owned::with_capacity(Self::HEADER_ROOM + BATCH_HEADER_SIZE);
        buffer.extend_from_slice(&[0; Self::HEADER_ROOM]);
        let buffer = read
            .read_more(buffer, BATCH_HEADER_SIZE)
            .await
            .map_err(|_| LinkError::ConnectionLost)?;
        let header = BatchHeader::decode(&buffer.as_slice()[Self::HEADER_ROOM..])?;
        let blob_len = header.blob_len()?;
        if blob_len > remaining - BATCH_HEADER_SIZE {
            return Err(LinkError::malformed("fetch batch runs past its section"));
        }
        let buffer = read
            .read_more(buffer, blob_len)
            .await
            .map_err(|_| LinkError::ConnectionLost)?;
        Ok(Self::from_buffer(buffer)?)
    }
}

impl FetchRequest {
    /// The longest the peer may hold the request, and so the least the
    /// caller must wait for the reply.
    pub(crate) fn request_timeout(&self, reply_margin: Duration) -> Duration {
        let margin = reply_margin.max(Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US));
        (self.wait + margin).min(Duration::from_micros(MAX_DEFERRED_POLL_TIMEOUT_US))
    }

    /// The wire request for the `targets` that one node serves.
    pub(crate) fn to_wire(
        &self,
        targets: Vec<FetchMessagesTarget>,
        reply_margin: Duration,
    ) -> Result<FetchMessagesRequest, LinkError> {
        let request = FetchMessagesRequest {
            consumer: self.consumer.clone(),
            stream_id: self.stream_id.clone(),
            topic_id: self.topic_id.clone(),
            wait_us: micros(self.wait),
            request_timeout_us: micros(self.request_timeout(reply_margin)),
            min_count: self.min_count,
            count: self.count,
            max_bytes: self.max_bytes,
            auto_commit: self.auto_commit,
            targets,
        };
        request.validate().map_err(LinkError::InvalidRequest)?;
        Ok(request)
    }
}

impl FetchTarget {
    pub(crate) const fn to_wire(self, incarnation: u64) -> FetchMessagesTarget {
        FetchMessagesTarget {
            partition_id: self.partition_id,
            strategy: match self.start {
                FetchStart::Offset(offset) => WirePollingStrategy::offset(offset),
                FetchStart::Next => WirePollingStrategy::next(),
                FetchStart::ChainFrom(offset) => WirePollingStrategy::chain_from(offset),
                FetchStart::ChainAfter(offset) => WirePollingStrategy::chain_after(offset),
            },
            max_bytes: self.max_bytes,
            incarnation,
            owner_generation: self.owner_generation,
        }
    }
}

/// The fields of a batch header that every piece of the batch keeps. A cut
/// changes only the message count, the length and the checksum.
const fn batch_identity(header: &BatchHeader) -> BatchHeader {
    BatchHeader {
        batch_length: 0,
        batch_checksum: 0,
        message_count: 0,
        ..*header
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
