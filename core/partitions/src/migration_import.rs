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

use crate::IggyPartition;
use crate::linked_append::LinkedGap;
use bytes::{BufMut, Bytes};
use iggy_binary_protocol::RoutedRequestHeader;
use iggy_binary_protocol::batch::{
    BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, MAX_TIMESTAMP_DELTA_MICROS,
};
use iggy_binary_protocol::requests::cluster::{
    WireImportedMessage, WireStoredOffset, WireStoredOffsets,
};
use iggy_common::{ConsumerKind, IggyError, calculate_checksum};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message};
use std::sync::atomic::Ordering;

pub(crate) use fence::{ImportFence, mark_import_resumption};
pub use fence::{ImportFenceRecord, ImportFenceTarget, MIGRATION_IMPORT_FENCE};

mod fence;

/// The owner generation of an offset the import stores. No owner reaches it:
/// generations count installs from one.
pub const IMPORTED_OFFSET_GENERATION: u64 = u64::MAX;

/// The committed offsets of one partition, each table ascending by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredOffsets {
    /// Offsets of single consumers, by consumer id.
    pub consumers: Vec<(u32, u64)>,
    /// Offsets of consumer groups, by group id.
    pub groups: Vec<(u32, u64)>,
    /// External positions keyed by group id in their own offset space.
    pub external_groups: Vec<(u32, u64)>,
}

/// One message of another cluster's partition, as a read of it returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportedMessage {
    /// The offset the source assigned.
    pub offset: u64,
    /// The message id the source stored, including zero.
    pub id: u128,
    /// The time the source stored the message's batch, in microseconds.
    pub timestamp: u64,
    /// The time the producer created the message, in microseconds.
    pub origin_timestamp: u64,
    /// The user headers in wire encoding, empty when the message has none.
    pub user_headers: Bytes,
    /// The message body.
    pub payload: Bytes,
}

/// Why imported messages do not make stored batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ImportBatchError {
    /// The request carries no message.
    #[error("an import request carries no message")]
    Empty,
    /// The messages do not take one offset each.
    #[error("the message at offset {found} does not follow offset {previous}")]
    NotContiguous {
        /// The offset of the message before.
        previous: u64,
        /// The offset that does not follow it.
        found: u64,
    },
    /// A message is too large for a stored batch.
    #[error("the message at offset {offset} does not fit a stored batch")]
    TooLarge {
        /// The offset of the message.
        offset: u64,
    },
    /// The log holds other messages at offsets the request repeats.
    #[error("the log holds another message at offset {offset}")]
    ConflictingDuplicate {
        /// The first offset whose message differs.
        offset: u64,
    },
    /// The request repeats offsets the log holds and goes on past its end.
    #[error("the request repeats offsets up to {next_offset} and goes on past them")]
    StraddlesEnd {
        /// The next offset of the log.
        next_offset: u64,
    },
    /// The request starts above the log's next offset after the first message.
    #[error("the request starts at {base_offset} above the next offset {next_offset}")]
    SkipsOffsets {
        /// The first offset of the request.
        base_offset: u64,
        /// The next offset of the log.
        next_offset: u64,
    },
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether a migration import feeds this partition, see
    /// [`iggy_common::TopicRuntimeOptions::migration_import`], and no fence
    /// ended it yet. Its log takes linked batches at their own offsets and
    /// the sends of clients.
    #[must_use]
    pub fn takes_imports(&self) -> bool {
        self.runtime_options.migration_import && !self.import_fenced()
    }

    /// Whether the applied history still takes import writes. Commits decide
    /// on it, so every replica decides the same.
    pub(crate) fn imports_open(&self) -> bool {
        self.runtime_options.migration_import && self.import_fence().is_none()
    }

    /// Whether the partition proposes an import prepare now: an import feeds
    /// it, this replica is a primary that takes requests, and its pipeline
    /// has room.
    #[must_use]
    pub fn takes_imported_batches(&self) -> bool {
        self.takes_imports() && !self.refuses_requests() && !self.local_request_must_queue()
    }

    /// The offsets of consumers and groups this replica committed.
    #[must_use]
    pub fn stored_offsets(&self) -> StoredOffsets {
        let consumers = self
            .consumer_offsets
            .borrow()
            .iter()
            .filter_map(|(id, offset)| {
                Some((
                    u32::try_from(*id).ok()?,
                    offset.offset.load(Ordering::Relaxed),
                ))
            })
            .collect();
        let groups = self
            .consumer_group_offsets
            .borrow()
            .iter()
            .filter_map(|(id, offset)| {
                Some((
                    u32::try_from(id.0).ok()?,
                    offset.offset.load(Ordering::Relaxed),
                ))
            })
            .collect();
        let mut external_groups = self
            .durable_consumer_offsets
            .committed_entries(ConsumerKind::ExternalGroup);
        external_groups.sort_unstable_by_key(|&(id, _)| id);
        StoredOffsets {
            consumers,
            groups,
            external_groups,
        }
    }

    /// The request that stores `offset` for the consumer or group
    /// `consumer_id` as the import does, without a group owner. Only a
    /// partition that [`Self::takes_imports`] admits it.
    ///
    /// # Errors
    /// [`IggyError::InvalidConfiguration`] when the namespace does not fit a
    /// request.
    pub fn imported_offset_request(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) -> Result<Message<RoutedRequestHeader>, IggyError> {
        Ok(self
            .build_poll_auto_commit_request(kind, consumer_id, offset)?
            .transmute_header(|mut header, stamped: &mut RoutedRequestHeader| {
                header.owner_generation = IMPORTED_OFFSET_GENERATION;
                *stamped = header;
            }))
    }
}

impl From<WireImportedMessage> for ImportedMessage {
    fn from(message: WireImportedMessage) -> Self {
        Self {
            offset: message.offset,
            id: message.id,
            timestamp: message.timestamp,
            origin_timestamp: message.origin_timestamp,
            user_headers: message.user_headers,
            payload: message.payload,
        }
    }
}

impl From<WireStoredOffsets> for StoredOffsets {
    fn from(offsets: WireStoredOffsets) -> Self {
        let pairs = |table: Vec<WireStoredOffset>| {
            table
                .into_iter()
                .map(|entry| (entry.id, entry.offset))
                .collect()
        };
        Self {
            consumers: pairs(offsets.consumers),
            groups: pairs(offsets.groups),
            external_groups: pairs(offsets.external_groups),
        }
    }
}

impl From<StoredOffsets> for WireStoredOffsets {
    fn from(offsets: StoredOffsets) -> Self {
        let entries = |table: Vec<(u32, u64)>| {
            table
                .into_iter()
                .map(|(id, offset)| WireStoredOffset { id, offset })
                .collect()
        };
        Self {
            consumers: entries(offsets.consumers),
            groups: entries(offsets.groups),
            external_groups: entries(offsets.external_groups),
        }
    }
}

/// The messages of the stored batches that `bytes` holds one after
/// another, as a poll returns them, with the fields an import compares.
///
/// # Errors
/// What [`decode_batch_slice`] refuses of a batch, and
/// [`IggyError::CannotReadMessage`] for bytes that end inside one.
pub fn imported_messages(bytes: &Bytes) -> Result<Vec<ImportedMessage>, IggyError> {
    let mut messages = Vec::new();
    let mut rest = bytes.as_ref();
    while !rest.is_empty() {
        let batch = decode_batch_slice(rest)?;
        let header = batch.header;
        let length = header.total_size();
        messages.extend(batch.iter().map(|view| ImportedMessage {
            offset: header.base_offset + u64::from(view.header.offset_delta),
            id: view.header.id,
            timestamp: header.base_timestamp,
            origin_timestamp: header.origin_timestamp + u64::from(view.header.timestamp_delta),
            user_headers: bytes.slice_ref(view.user_headers),
            payload: bytes.slice_ref(view.payload),
        }));
        rest = rest.get(length..).ok_or(IggyError::CannotReadMessage)?;
    }
    Ok(messages)
}

/// Where an import request falls against the log of its partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportPlacement {
    /// The request continues the log: append it, crossing a gap when allowed.
    Append(LinkedGap),
    /// The request repeats offsets the log holds: compare it with them.
    Resent,
}

/// Where a request whose first offset is `base_offset` falls in a log whose
/// next offset is `next_offset`.
///
/// Only a log that never held a message may skip offsets, the ones the
/// source trimmed before the transfer. A later skip would hide lost messages.
///
/// # Errors
/// [`ImportBatchError::SkipsOffsets`] for a skip past the first message.
pub const fn place_import(
    base_offset: u64,
    next_offset: u64,
) -> Result<ImportPlacement, ImportBatchError> {
    if base_offset < next_offset {
        Ok(ImportPlacement::Resent)
    } else if base_offset == next_offset {
        Ok(ImportPlacement::Append(LinkedGap::Refuse))
    } else if next_offset == 0 {
        Ok(ImportPlacement::Append(LinkedGap::Continue))
    } else {
        Err(ImportBatchError::SkipsOffsets {
            base_offset,
            next_offset,
        })
    }
}

/// Whether `resent` repeats exactly what the log holds in `stored`, the
/// messages a read of the same offsets returned.
///
/// # Errors
/// [`ImportBatchError::ConflictingDuplicate`] when one message differs, and
/// [`ImportBatchError::StraddlesEnd`] when `resent` goes past the last
/// stored offset.
pub fn verify_resent(
    stored: &[ImportedMessage],
    resent: &[ImportedMessage],
    next_offset: u64,
) -> Result<(), ImportBatchError> {
    if resent
        .last()
        .is_some_and(|message| message.offset >= next_offset)
    {
        return Err(ImportBatchError::StraddlesEnd { next_offset });
    }
    for message in resent {
        let held = stored
            .first()
            .and_then(|first| message.offset.checked_sub(first.offset))
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|index| stored.get(index));
        if held != Some(message) {
            return Err(ImportBatchError::ConflictingDuplicate {
                offset: message.offset,
            });
        }
    }
    Ok(())
}

/// The stored batches that hold `messages` at their source offsets.
///
/// Messages the source stored at one time share a batch, as they did at the
/// source: each keeps its id, its server and origin timestamps, its user
/// headers and its payload. A run whose origin timestamps spread further
/// than one batch can count is split, which a read returns the same.
///
/// # Errors
/// See [`ImportBatchError`].
pub fn stored_batches(
    namespace: IggyNamespace,
    messages: &[ImportedMessage],
) -> Result<Vec<Vec<u8>>, ImportBatchError> {
    import_batches(namespace, messages)?
        .map(|batch| {
            batch.map(|batch| batch.buffer.as_slice()[size_of::<RoutedRequestHeader>()..].to_vec())
        })
        .collect()
}

/// A batch ready for [`crate::linked_request_in`].
pub struct ImportBatch {
    /// Storage for the request header followed by the batch and its frames.
    pub buffer: Owned<MESSAGE_ALIGN>,
    /// Messages in this batch.
    pub count: u32,
}

/// Build each batch only when its primary has room to propose it.
///
/// # Errors
/// Returns an error before any proposal for an empty or noncontiguous step.
/// Each item may also fail if the batch does not fit.
pub fn import_batches(
    namespace: IggyNamespace,
    mut messages: &[ImportedMessage],
) -> Result<impl Iterator<Item = Result<ImportBatch, ImportBatchError>> + '_, ImportBatchError> {
    check_contiguous(messages)?;
    Ok(std::iter::from_fn(move || {
        if messages.is_empty() {
            return None;
        }
        let (batch, rest) = messages.split_at(run_length(messages));
        messages = rest;
        Some(stored_batch(namespace, batch))
    }))
}

fn check_contiguous(messages: &[ImportedMessage]) -> Result<(), ImportBatchError> {
    if messages.is_empty() {
        return Err(ImportBatchError::Empty);
    }
    for pair in messages.windows(2) {
        if pair[0].offset.checked_add(1) != Some(pair[1].offset) {
            return Err(ImportBatchError::NotContiguous {
                previous: pair[0].offset,
                found: pair[1].offset,
            });
        }
    }
    Ok(())
}

/// How many leading messages of `messages` one batch holds.
fn run_length(messages: &[ImportedMessage]) -> usize {
    let first = &messages[0];
    let (mut earliest, mut latest) = (first.origin_timestamp, first.origin_timestamp);
    let mut length = 1;
    for message in &messages[1..] {
        earliest = earliest.min(message.origin_timestamp);
        latest = latest.max(message.origin_timestamp);
        if message.timestamp != first.timestamp || latest - earliest > MAX_TIMESTAMP_DELTA_MICROS {
            break;
        }
        length += 1;
    }
    length
}

fn stored_batch(
    namespace: IggyNamespace,
    messages: &[ImportedMessage],
) -> Result<ImportBatch, ImportBatchError> {
    const REQUEST: usize = size_of::<RoutedRequestHeader>();
    const PREFIX: usize = REQUEST + BATCH_HEADER_SIZE;
    let first = &messages[0];
    let too_large = |message: &ImportedMessage| ImportBatchError::TooLarge {
        offset: message.offset,
    };
    let mut origin = first.origin_timestamp;
    let mut size = PREFIX;
    for message in messages {
        origin = origin.min(message.origin_timestamp);
        size = size
            .checked_add(BATCH_MESSAGE_HEADER_SIZE)
            .and_then(|size| size.checked_add(message.payload.len()))
            .and_then(|size| size.checked_add(message.user_headers.len()))
            .filter(|&size| u32::try_from(size).is_ok())
            .ok_or_else(|| too_large(message))?;
    }
    let count = u32::try_from(messages.len()).map_err(|_| too_large(first))?;
    let mut buffer = Owned::with_capacity(size);
    buffer.extend_from_slice(&[0; PREFIX]);
    for (index, message) in (0..count).zip(messages) {
        let start = buffer.as_slice().len();
        let mut frame = [0; BATCH_MESSAGE_HEADER_SIZE];
        let mut fields = &mut frame[size_of::<u64>()..];
        fields.put_u128_le(message.id);
        fields.put_u32_le(index);
        fields.put_u32_le(
            u32::try_from(message.origin_timestamp - origin).map_err(|_| too_large(message))?,
        );
        fields
            .put_u32_le(u32::try_from(message.user_headers.len()).map_err(|_| too_large(message))?);
        fields.put_u32_le(u32::try_from(message.payload.len()).map_err(|_| too_large(message))?);
        buffer.extend_from_slice(&frame);
        buffer.extend_from_slice(&message.payload);
        buffer.extend_from_slice(&message.user_headers);
        let (checksum, content) = buffer.as_mut_slice()[start..].split_at_mut(size_of::<u64>());
        checksum.copy_from_slice(&calculate_checksum(content).to_le_bytes());
    }
    let mut header = BatchHeader::new(
        namespace.partition_id() as u64,
        origin,
        (size - REQUEST) as u64,
        count,
    );
    header.base_offset = first.offset;
    header.base_timestamp = first.timestamp;
    header.batch_checksum = header.checksum_for_blob(&buffer.as_slice()[PREFIX..]);
    header.encode_into(&mut buffer.as_mut_slice()[REQUEST..PREFIX]);
    Ok(ImportBatch { buffer, count })
}

#[cfg(test)]
mod tests;
