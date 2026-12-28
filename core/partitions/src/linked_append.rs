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

//! The append of a partition whose log a link feeds.
//!
//! Such a partition holds a copy of a partition of another cluster: the
//! batches that cluster stored, at its offsets and with its timestamps. The
//! node reads them from the other cluster and hands each one over as a
//! [`linked_request`]. The primary proposes it as a `SendMessages` prepare
//! whose batch carries the linked bits of
//! [`iggy_binary_protocol::linked`], and no replica stamps it.
//!
//! A linked batch is appended only where the log ends, so each offset of the
//! other cluster lands once whatever is delivered twice or out of order. The
//! primary refuses any other batch before it becomes a prepare, with a
//! [`LinkedAppendError`] that names the log's next offset.
//!
//! The one way past an offset the log does not hold is a batch that the
//! caller lets continue the log above its next offset
//! ([`LinkedGap::Continue`]): the other cluster deleted the offsets between.
//! The primary marks that batch with the offset where the gap starts, the
//! log's next one, and every replica then starts a new segment at its base
//! offset, so no segment names an offset the log does not hold. The mark
//! stays on the stored batch under its checksum: it is what lets the WAL, a
//! restart and a state transfer take a segment that starts above the end of
//! the one before it, and only when that end is just below the gap.

use crate::{IggyPartition, LinkGeneration, Segment};
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::linked::{self, LinkedStart};
use iggy_binary_protocol::placement::stored_header;
use iggy_binary_protocol::{Command, Operation, ReplyHeader, RoutedRequestHeader};
use journal::superblock::SuperblockStore;
use message_bus::{AUTO_COMMIT_CLIENT_ID, MessageBus};
use server_common::iobuf::Owned;
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message, SegmentStorage};

/// Why a batch read from another cluster cannot be handed to a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkedBatchError {
    /// The bytes are not one whole batch with valid checksums.
    #[error("the bytes are not one whole batch with valid checksums")]
    Malformed,
    /// The batch belongs to another partition.
    #[error("the batch belongs to partition {batch} and not to partition {partition}")]
    OtherPartition {
        /// The partition the batch names.
        batch: u64,
        /// The partition it was handed to.
        partition: u64,
    },
    /// The batch holds no message.
    #[error("the batch holds no message")]
    Empty,
    /// The batch is a part of a stored batch.
    #[error("the batch is a part of a stored batch: message {index} has offset delta {delta}")]
    PartialBatch {
        /// The position of the first message out of place.
        index: u32,
        /// The offset delta that message carries.
        delta: u32,
    },
    /// The batch carries flags that only a server sets.
    #[error("the batch carries flags that only a server sets")]
    ServerFlags,
    /// The batch is larger than a request.
    #[error("the batch is larger than a request")]
    TooLarge,
}

/// Why a partition did not propose a linked batch. Nothing was written, and
/// a retry of the same batch gets the same answer until the log moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkedAppendError {
    /// No link feeds the log of this partition.
    #[error("no link feeds the log of this partition")]
    NotLinked,
    /// The request is not a linked batch for this partition.
    #[error("the request is not a linked batch for this partition")]
    NotLinkedBatch,
    /// The log holds the first offsets of the batch already.
    #[error("the batch starts at offset {base_offset}, below the log's next offset {next_offset}")]
    RepeatsOffsets {
        /// The first offset of the batch.
        base_offset: u64,
        /// The offset the log takes next.
        next_offset: u64,
    },
    /// The log does not hold the offsets before the batch, and the caller
    /// did not let the log continue above them.
    #[error("the batch starts at offset {base_offset}, above the log's next offset {next_offset}")]
    SkipsOffsets {
        /// The first offset of the batch.
        base_offset: u64,
        /// The offset the log takes next.
        next_offset: u64,
    },
}

/// What a partition does with a linked batch that starts above the log's
/// next offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkedGap {
    /// Refuse it: an offset in between may still arrive.
    Refuse,
    /// Continue the log at the batch. The other cluster no longer holds the
    /// offsets in between, so they never arrive, and a poll of one of them
    /// reads on from the batch.
    Continue,
}

/// The whole batches in `fetched`, the batches of one partition as a fetch
/// of another cluster returned them, oldest first.
///
/// A fetch cuts the first and the last batch it returns to the messages that
/// were asked for. This refuses a batch that starts inside a stored one. It
/// cannot tell a batch that ends inside a stored one from a whole batch, so
/// the caller must fetch in a way that returns only whole batches.
///
/// # Errors
/// See [`LinkedBatchError`]. `partition_id` is the partition's number in its
/// topic, which a batch states in its header.
pub fn linked_batches(fetched: &[u8], partition_id: u64) -> Result<Vec<&[u8]>, LinkedBatchError> {
    let mut batches = Vec::new();
    let mut rest = fetched;
    while !rest.is_empty() {
        let header = whole_batch(rest, partition_id)?;
        let (batch, after) = rest.split_at(header.total_size());
        batches.push(batch);
        rest = after;
    }
    Ok(batches)
}

/// The request that appends `batch` to the partition `namespace`, for
/// [`IggyPartition::on_linked_request`].
///
/// `batch` is one whole batch exactly as the other cluster stored it: its
/// header with that cluster's `base_offset`, `base_timestamp`,
/// `origin_timestamp`, checksum and producer, then its messages. Its
/// `partition_id` must be the number of `namespace`'s partition in its topic,
/// which the checksum covers.
///
/// `incarnation` is the partition's `created_revision`, and `metadata_op` the
/// metadata operation the node has applied. The request answers to no client:
/// its reply goes to the sender the caller passes with it.
///
/// # Errors
/// See [`LinkedBatchError`].
pub fn linked_request(
    namespace: IggyNamespace,
    incarnation: u64,
    metadata_op: u64,
    batch: &[u8],
) -> Result<Message<RoutedRequestHeader>, LinkedBatchError> {
    let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(size_of::<RoutedRequestHeader>());
    buffer.extend_from_slice(batch);
    linked_request_in(namespace, incarnation, metadata_op, buffer)
}

/// [`linked_request`] for a batch that `buffer` holds behind room for the
/// request header: `size_of::<RoutedRequestHeader>()` bytes, then the batch.
/// The request takes the buffer, so the messages are not copied.
///
/// # Errors
/// As [`linked_request`].
pub fn linked_request_in(
    namespace: IggyNamespace,
    incarnation: u64,
    metadata_op: u64,
    mut buffer: Owned<MESSAGE_ALIGN>,
) -> Result<Message<RoutedRequestHeader>, LinkedBatchError> {
    let header_size = size_of::<RoutedRequestHeader>();
    let batch = buffer
        .as_slice()
        .get(header_size..)
        .ok_or(LinkedBatchError::Malformed)?;
    let header = whole_batch(batch, namespace.partition_id() as u64)?;
    if batch.len() != header.total_size() {
        return Err(LinkedBatchError::Malformed);
    }
    linked::mark_linked(&mut buffer.as_mut_slice()[header_size..], LinkedStart::Next)
        .map_err(|_| LinkedBatchError::Malformed)?;
    linked_envelope(
        namespace,
        incarnation,
        metadata_op,
        header.base_offset,
        buffer,
    )
}

pub fn linked_envelope(
    namespace: IggyNamespace,
    incarnation: u64,
    metadata_op: u64,
    base_offset: u64,
    mut buffer: Owned<MESSAGE_ALIGN>,
) -> Result<Message<RoutedRequestHeader>, LinkedBatchError> {
    let size = u32::try_from(buffer.as_slice().len()).map_err(|_| LinkedBatchError::TooLarge)?;
    let (room, _) = buffer
        .as_mut_slice()
        .split_at_mut(size_of::<RoutedRequestHeader>());
    room.fill(0);
    let request = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(room)
        .map_err(|_| LinkedBatchError::Malformed)?;
    *request = RoutedRequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        size,
        client: AUTO_COMMIT_CLIENT_ID,
        session: 1,
        // A request number is above zero, and this one is the same for
        // every hand-over of the batch.
        request: base_offset.saturating_add(1),
        group: namespace.inner(),
        partition_incarnation: incarnation,
        minimum_metadata_op: metadata_op,
        metadata_watermark: metadata_op,
        ..Default::default()
    };
    Message::try_from(buffer).map_err(|_| LinkedBatchError::Malformed)
}

/// The header of the whole batch at the start of `bytes`, checked in full.
fn whole_batch(bytes: &[u8], partition_id: u64) -> Result<BatchHeader, LinkedBatchError> {
    if linked::carries_linked_flags(bytes) {
        return Err(LinkedBatchError::ServerFlags);
    }
    let batch = decode_batch_slice(bytes).map_err(|_| LinkedBatchError::Malformed)?;
    if batch.header.partition_id != partition_id {
        return Err(LinkedBatchError::OtherPartition {
            batch: batch.header.partition_id,
            partition: partition_id,
        });
    }
    if batch.message_count() == 0 {
        return Err(LinkedBatchError::Empty);
    }
    for (index, message) in (0..).zip(batch.iter()) {
        if message.header.offset_delta != index {
            return Err(LinkedBatchError::PartialBatch {
                index,
                delta: message.header.offset_delta,
            });
        }
    }
    Ok(batch.header)
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Say whether a link feeds this partition's log. While it does, the
    /// partition takes its messages from [`Self::on_linked_request`] alone
    /// and refuses the sends of clients. While it does not, it refuses
    /// linked batches. Every replica of the partition must be told the same.
    ///
    /// Call it before the partition takes its first prepare and before
    /// [`Self::restore_offset_frontier`]: its log holds one kind of batch,
    /// and its offsets are the other cluster's, so it reserves none.
    pub const fn set_linked(&mut self, linked: bool) {
        self.linked = linked;
    }

    /// Whether a link feeds this partition's log, see [`Self::set_linked`].
    #[must_use]
    pub const fn is_linked(&self) -> bool {
        self.linked
    }

    /// The offset a linked batch must start at to be appended now: the one
    /// after the last offset this replica journaled, committed or not. Zero
    /// for a log that never held a message.
    ///
    /// Only the primary's answer says where the log ends.
    #[must_use]
    pub fn linked_next_offset(&self) -> u64 {
        self.mint_frontier()
    }

    /// Whether this replica is where the link appends and stores the
    /// shadow's position on the origin: a link feeds the log, and the replica
    /// acts as the primary, as [`Self::state_machines_current`] says, without
    /// a primaryship ceded at boot. It may still answer a batch as not
    /// accepted for a while, see [`Self::takes_linked_batches`].
    #[must_use]
    pub fn leads_linked_log(&self) -> bool {
        self.linked && self.state_machines_current() && !self.consensus().has_ceded_primaryship()
    }

    /// The generation that this replica's stores of the link position name on
    /// the origin: the incarnation of the partition, then the view in which
    /// the replica leads its log. A primary that a view change deposed names
    /// a lower one than its successor, and so does a shadow topic replaced by
    /// a newer one.
    #[must_use]
    pub const fn link_generation(&self) -> LinkGeneration {
        LinkGeneration {
            revision: self.created_revision(),
            view: self.consensus().view(),
        }
    }

    /// Whether [`Self::on_linked_request`] proposes a batch now: a link
    /// feeds the log, this replica is a primary that takes requests, and its
    /// pipeline has room. A batch handed over otherwise is answered as not
    /// accepted.
    #[must_use]
    pub fn takes_linked_batches(&self) -> bool {
        self.linked && !self.refuses_requests() && !self.local_request_must_queue()
    }

    /// Propose `message`, a [`linked_request`], as a prepare that appends its
    /// batch at the offsets the batch carries.
    ///
    /// The batch must start at [`Self::linked_next_offset`]. One that starts
    /// above it is refused, or continues the log there when `gap` says so.
    ///
    /// `reply` gets the committed result, or a refusal that is not about the
    /// batch: this replica is not the primary, or cannot take a request now.
    /// The codes are those of a client's send. A request that would have to
    /// wait for room in the pipeline is refused as not accepted, so the
    /// caller hands over as many as [`Self::takes_linked_batches`] allows.
    ///
    /// # Errors
    /// See [`LinkedAppendError`]. Nothing was proposed, and `reply` gets no
    /// answer.
    ///
    /// # Panics
    /// As [`Self::on_request`].
    pub async fn on_linked_request(
        &mut self,
        mut message: Message<RoutedRequestHeader>,
        gap: LinkedGap,
        reply: Option<consensus::Sender<Message<ReplyHeader>>>,
    ) -> Result<(), LinkedAppendError> {
        if !self.linked && !self.takes_imports() {
            return Err(LinkedAppendError::NotLinked);
        }
        let batch = self
            .linked_request_batch(&message)
            .ok_or(LinkedAppendError::NotLinkedBatch)?;
        // Only a primary that takes requests knows where the log ends. Any
        // other replica answers through `reply`, as it does for a client.
        if !self.refuses_requests() {
            let start = self.linked_batch_start(&batch, gap)?;
            let header_size = size_of::<RoutedRequestHeader>();
            let body_end = message.header().size as usize;
            // `linked_request_batch` checked the checksums of the batch.
            linked::mark_linked(&mut message.as_mut_slice()[header_size..body_end], start)
                .map_err(|_| LinkedAppendError::NotLinkedBatch)?;
        }
        self.admit_linked_request(message, reply).await;
        Ok(())
    }

    /// The batch header of `message` when it is a linked `SendMessages`
    /// request for this partition that holds exactly one batch.
    fn linked_request_batch(&self, message: &Message<RoutedRequestHeader>) -> Option<BatchHeader> {
        let header = message.header();
        // The prepare checksum uses the shared id to distinguish imports
        // from client sends that resume a log above a gap.
        if header.operation != Operation::SendMessages
            || header.client != AUTO_COMMIT_CLIENT_ID
            || header.group != self.namespace().inner()
        {
            return None;
        }
        let body = message
            .as_slice()
            .get(size_of::<RoutedRequestHeader>()..header.size as usize)?;
        let _: LinkedStart = linked::linked_start(body)?;
        // The checksums make the batch the one another cluster stored. A
        // backup checks them too, so a batch that fails them would stall the
        // group once this primary journaled it.
        let batch = decode_batch_slice(body).ok()?;
        (batch.header.total_size() == body.len()
            && batch.message_count() > 0
            && batch.header.partition_id == self.namespace().partition_id() as u64)
            .then_some(batch.header)
    }

    /// Whether the batch of the linked request `message` still continues
    /// this replica's log as it is marked to.
    pub(crate) fn linked_request_continues_log(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> bool {
        message
            .as_slice()
            .get(size_of::<RoutedRequestHeader>()..message.header().size as usize)
            .and_then(|body| Some((linked::linked_start(body)?, stored_header(body).ok()?)))
            .is_some_and(|(start, batch)| {
                Self::linked_batch_continues_log(start, batch.base_offset, self.mint_frontier())
            })
    }

    /// Where `batch` starts in this replica's log, or why it cannot be
    /// appended now.
    pub(crate) fn linked_batch_start(
        &self,
        batch: &BatchHeader,
        gap: LinkedGap,
    ) -> Result<LinkedStart, LinkedAppendError> {
        let base_offset = batch.base_offset;
        let next_offset = self.linked_next_offset();
        match base_offset.cmp(&next_offset) {
            std::cmp::Ordering::Less => Err(LinkedAppendError::RepeatsOffsets {
                base_offset,
                next_offset,
            }),
            std::cmp::Ordering::Equal => Ok(LinkedStart::Next),
            std::cmp::Ordering::Greater if gap == LinkedGap::Refuse => {
                Err(LinkedAppendError::SkipsOffsets {
                    base_offset,
                    next_offset,
                })
            }
            std::cmp::Ordering::Greater => Ok(LinkedStart::AfterGap {
                gap_start: next_offset,
            }),
        }
    }

    /// Whether `start` and `base_offset` of a linked batch continue this
    /// replica's log, whose next offset is `next_offset`. Every replica
    /// applies this to a linked prepare before it journals it.
    pub(crate) const fn linked_batch_continues_log(
        start: LinkedStart,
        base_offset: u64,
        next_offset: u64,
    ) -> bool {
        match start {
            LinkedStart::Next => base_offset == next_offset,
            LinkedStart::AfterGap { .. } => base_offset > next_offset,
        }
    }

    /// Rotate an in-memory log or reuse its empty active segment.
    /// Only a linked append that skips offsets marks the new segment as a gap.
    pub(crate) fn start_in_memory_segment(&mut self, start_offset: u64, after_gap: bool) {
        let active = self.log.active_segment_mut();
        if active.size.as_bytes_u64() == 0 {
            active.start_offset = start_offset;
            active.end_offset = start_offset;
            active.starts_after_gap = after_gap;
            return;
        }
        active.sealed = true;
        let mut planted = Segment::new(start_offset, active.max_size);
        planted.starts_after_gap = after_gap;
        self.log
            .add_persisted_segment(planted, SegmentStorage::default(), None, None);
        self.stats.increment_segments_count(1);
    }

    /// Whether no file backs this replica's segments, so a segment starts
    /// above a gap without a rotation job.
    pub(crate) fn holds_log_in_memory(&self) -> bool {
        self.partition_dir.is_none()
            && self.log.index_writers().last().is_none_or(Option::is_none)
            && self
                .log
                .messages_writers()
                .last()
                .is_none_or(Option::is_none)
            && self
                .persistence
                .as_ref()
                .is_none_or(|persistence| persistence.segment_checkpoint().is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
    use server_common::send_messages::{
        IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    };

    const PARTITION_ID: usize = 2;
    const INCARNATION: u64 = 7;
    const METADATA_OP: u64 = 31;

    fn namespace() -> IggyNamespace {
        IggyNamespace::new(1, 1, PARTITION_ID)
    }

    /// A batch of `payloads` as a cluster stored it at `base_offset`.
    fn stored_batch(base_offset: u64, payloads: &[&'static [u8]]) -> Vec<u8> {
        let mut messages = IggyMessages::with_capacity(payloads.len());
        for payload in payloads {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    payload_length: u32::try_from(payload.len()).unwrap(),
                    ..Default::default()
                },
                payload: Bytes::from_static(payload),
                user_headers: None,
            });
        }
        let mut owned = SendMessagesOwned::from_messages(namespace(), &messages).unwrap();
        owned.header.base_offset = base_offset;
        owned.header.base_timestamp = 1_700_000_000_000_000 + base_offset;
        owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
        let mut batch = vec![0; BATCH_HEADER_SIZE];
        owned.header.encode_into(&mut batch);
        batch.extend_from_slice(&owned.blob);
        batch
    }

    /// The batch a fetch returns when it starts at the second message of
    /// `whole`: the header counts what it returns, and the message keeps the
    /// offset delta it was stored with.
    fn batch_from_second_message(whole: &[u8]) -> Vec<u8> {
        let stored = decode_batch_slice(whole).unwrap();
        let second = stored.iter_with_offsets().nth(1).unwrap();
        let blob = &stored.blob()[second.start..];
        let mut header = stored.header;
        header.message_count -= 1;
        header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
        header.batch_checksum = header.checksum_for_blob(blob);
        let mut batch = vec![0; BATCH_HEADER_SIZE];
        header.encode_into(&mut batch);
        batch.extend_from_slice(blob);
        batch
    }

    #[test]
    fn given_a_stored_batch_when_building_its_request_should_mark_it_linked_and_keep_its_bytes() {
        let batch = stored_batch(40, &[b"first", b"second"]);

        let request = linked_request(namespace(), INCARNATION, METADATA_OP, &batch).unwrap();

        let header = *request.header();
        assert_eq!(header.operation, Operation::SendMessages);
        assert_eq!(header.client, AUTO_COMMIT_CLIENT_ID);
        assert_eq!(header.group, namespace().inner());
        assert_eq!(header.partition_incarnation, INCARNATION);
        assert_eq!(header.metadata_watermark, METADATA_OP);
        let body = &request.as_slice()[size_of::<RoutedRequestHeader>()..header.size as usize];
        assert_eq!(linked::linked_start(body), Some(LinkedStart::Next));
        let mut unmarked = body.to_vec();
        linked::clear_linked(&mut unmarked).unwrap();
        assert_eq!(unmarked, batch, "the request must carry the stored bytes");
    }

    #[test]
    fn given_bytes_that_are_not_one_stored_batch_when_building_a_request_should_refuse_them() {
        let whole = stored_batch(40, &[b"first", b"second"]);
        let mut damaged = whole.clone();
        *damaged.last_mut().unwrap() ^= 1;
        let mut marked = whole.clone();
        linked::mark_linked(&mut marked, LinkedStart::Next).unwrap();
        let mut trailing = whole.clone();
        trailing.push(0);
        let cases = [
            (damaged, LinkedBatchError::Malformed),
            (marked, LinkedBatchError::ServerFlags),
            (trailing, LinkedBatchError::Malformed),
            (
                batch_from_second_message(&whole),
                LinkedBatchError::PartialBatch { index: 0, delta: 1 },
            ),
        ];
        for (bytes, expected) in cases {
            assert_eq!(
                linked_request(namespace(), INCARNATION, METADATA_OP, &bytes).err(),
                Some(expected)
            );
        }
        assert_eq!(
            linked_request(
                IggyNamespace::new(1, 1, 5),
                INCARNATION,
                METADATA_OP,
                &whole
            )
            .err(),
            Some(LinkedBatchError::OtherPartition {
                batch: PARTITION_ID as u64,
                partition: 5
            })
        );
    }

    #[test]
    fn given_fetched_batches_when_splitting_should_return_each_whole_batch_in_order() {
        let first = stored_batch(40, &[b"first", b"second"]);
        let second = stored_batch(42, &[b"third"]);
        let fetched = [first.as_slice(), second.as_slice()].concat();

        let batches = linked_batches(&fetched, PARTITION_ID as u64).unwrap();

        assert_eq!(batches, [first.as_slice(), second.as_slice()]);
        assert_eq!(linked_batches(&[], PARTITION_ID as u64), Ok(Vec::new()));
        assert_eq!(
            linked_batches(&fetched[..fetched.len() - 1], PARTITION_ID as u64),
            Err(LinkedBatchError::Malformed)
        );
    }
}
