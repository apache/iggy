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
use crate::linked_append::{LinkedAppendError, LinkedGap, linked_envelope};
use bytes::Bytes;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchRef};
use iggy_binary_protocol::linked::LinkedStart;
use iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_OFFSETS;
use iggy_binary_protocol::requests::cluster::{
    WireImportedBatches, WireStoredOffset, WireStoredOffsets,
};
use iggy_binary_protocol::{ReplyHeader, RoutedRequestHeader};
use iggy_common::{ConsumerKind, IggyError, calculate_checksum};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message};

pub(crate) use fence::{ImportFence, mark_import_resumption};
pub use fence::{ImportFenceRecord, ImportFenceTarget, MIGRATION_IMPORT_FENCE};
pub use iggy_binary_protocol::requests::cluster::WireImportedMessage as ImportedMessage;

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

/// Why imported messages do not make stored batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ImportBatchError {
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
    /// [`server_common::PartitionRuntimeOptions::migration_import`], and no fence
    /// ended it yet. Its log takes linked batches at their own offsets and
    /// the sends of clients.
    #[must_use]
    pub fn takes_imports(&self) -> bool {
        self.migration_import && !self.import_fenced()
    }

    /// Whether the applied history still takes import writes. Commits decide
    /// on it, so every replica decides the same.
    pub(crate) fn imports_open(&self) -> bool {
        self.migration_import && self.import_fence().is_none()
    }

    /// Whether the partition proposes an import prepare now: an import feeds
    /// it, this replica is a primary that takes requests, and its pipeline
    /// has room.
    #[must_use]
    pub fn takes_imported_batches(&self) -> bool {
        self.takes_imports() && !self.refuses_requests() && !self.local_request_must_queue()
    }

    /// Whether each committed offset table fits in a migration reply.
    #[must_use]
    pub fn migration_offsets_fit(&self) -> bool {
        [
            ConsumerKind::Consumer,
            ConsumerKind::ConsumerGroup,
            ConsumerKind::ExternalGroup,
        ]
        .into_iter()
        .all(|kind| self.durable_consumer_offsets.count(kind) <= MAX_IMPORT_OFFSETS)
    }

    /// The offsets of consumers and groups this replica committed.
    #[must_use]
    pub fn stored_offsets(&self) -> StoredOffsets {
        let sorted = |kind| {
            let mut offsets = self.durable_consumer_offsets.committed_entries(kind);
            offsets.sort_unstable_by_key(|&(id, _)| id);
            offsets
        };
        StoredOffsets {
            consumers: sorted(ConsumerKind::Consumer),
            groups: sorted(ConsumerKind::ConsumerGroup),
            external_groups: sorted(ConsumerKind::ExternalGroup),
        }
    }

    /// The request that stores `offset` for the consumer or group
    /// `consumer_id` as the import does, without a group owner. Only a
    /// partition that [`Self::takes_imports`] admits it. Returns `None` if the exact position is durable.
    ///
    /// # Errors
    /// [`IggyError::InvalidConfiguration`] when the namespace does not fit a
    /// request. A pending store returns [`IggyError::TransientNotAccepted`].
    /// A retry that changes an imported position returns [`IggyError::ClusterRequestMismatch`].
    pub fn imported_offset_request(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) -> Result<Option<Message<RoutedRequestHeader>>, IggyError> {
        if self.consumer_offset_is_blocked(kind, consumer_id, Some(offset), true) {
            return Err(IggyError::TransientNotAccepted);
        }
        if let Some(held) = self.committed_offset(kind, consumer_id) {
            return if held == offset {
                Ok(None)
            } else {
                Err(IggyError::ClusterRequestMismatch)
            };
        }
        Ok(Some(
            self.build_poll_auto_commit_request(kind, consumer_id, offset)?
                .transmute_header(|mut header, stamped: &mut RoutedRequestHeader| {
                    header.owner_generation = IMPORTED_OFFSET_GENERATION;
                    *stamped = header;
                }),
        ))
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
pub fn verify_resent<'a>(
    stored: &[ImportedMessage],
    resent: impl Iterator<Item = ImportedMessage<&'a [u8]>>,
    next_offset: u64,
) -> Result<u32, ImportBatchError> {
    let mut verified = 0;
    for message in resent {
        if message.offset >= next_offset {
            return Err(ImportBatchError::StraddlesEnd { next_offset });
        }
        let held = stored
            .first()
            .and_then(|first| message.offset.checked_sub(first.offset))
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|index| stored.get(index));
        if !held.is_some_and(|held| {
            held.offset == message.offset
                && held.id == message.id
                && held.timestamp == message.timestamp
                && held.origin_timestamp == message.origin_timestamp
                && held.payload == message.payload
                && held.user_headers == message.user_headers
        }) {
            return Err(ImportBatchError::ConflictingDuplicate {
                offset: message.offset,
            });
        }
        verified += 1;
    }
    Ok(verified)
}

/// A verified import batch, possibly starting after a checked duplicate prefix.
pub struct ImportBatch<'a> {
    batch: BatchRef<'a>,
    skip: u32,
}

impl ImportBatch<'_> {
    /// The first message to append.
    #[must_use]
    pub const fn base_offset(&self) -> u64 {
        self.batch.header.base_offset + self.skip as u64
    }

    /// The number of messages remaining after the duplicate prefix.
    #[must_use]
    pub const fn count(&self) -> u32 {
        self.batch.header.message_count - self.skip
    }

    fn request(
        &self,
        namespace: IggyNamespace,
        incarnation: u64,
        metadata_op: u64,
        start: LinkedStart,
    ) -> Result<Message<RoutedRequestHeader>, LinkedAppendError> {
        const REQUEST: usize = size_of::<RoutedRequestHeader>();
        const PREFIX: usize = REQUEST + BATCH_HEADER_SIZE;
        let mut header = self.batch.header;
        if header.partition_id != namespace.partition_id() as u64 {
            return Err(LinkedAppendError::NotLinkedBatch);
        }
        let skipped = if self.skip == 0 {
            0
        } else {
            self.batch
                .iter_with_offsets()
                .nth(self.skip as usize)
                .ok_or(LinkedAppendError::NotLinkedBatch)?
                .start
        };
        let blob = &self.batch.blob()[skipped..];
        let mut buffer = Owned::<MESSAGE_ALIGN>::with_capacity(PREFIX + blob.len());
        buffer.extend_from_slice(&[0; PREFIX]);
        buffer.extend_from_slice(blob);
        header.base_offset = self.base_offset();
        header.message_count = self.count();
        header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
        header.linked = Some(start);
        if self.skip != 0 {
            // Only a retry that cuts through a batch changes frame-relative offsets.
            const DELTA: usize = size_of::<u64>() + size_of::<u128>();
            let body = &mut buffer.as_mut_slice()[PREFIX..];
            for (index, frame) in
                (0..header.message_count).zip(BatchRef::new(header, blob).iter_with_offsets())
            {
                let bytes = &mut body[frame.start..frame.end];
                bytes[DELTA..DELTA + size_of::<u32>()].copy_from_slice(&index.to_le_bytes());
                let (checksum, content) = bytes.split_at_mut(size_of::<u64>());
                checksum.copy_from_slice(&calculate_checksum(content).to_le_bytes());
            }
        }
        header.batch_checksum = header.checksum_for_blob(&buffer.as_slice()[PREFIX..]);
        header.encode_into(&mut buffer.as_mut_slice()[REQUEST..PREFIX]);
        linked_envelope(
            namespace,
            incarnation,
            metadata_op,
            header.base_offset,
            buffer,
        )
        .map_err(|_| LinkedAppendError::NotLinkedBatch)
    }
}

/// Walk the native batches that remain after comparing `skip` committed messages.
pub fn import_batches(
    messages: &WireImportedBatches,
    mut skip: u32,
) -> impl Iterator<Item = ImportBatch<'_>> {
    messages.batches().filter_map(move |batch| {
        if skip >= batch.message_count() {
            skip -= batch.message_count();
            return None;
        }
        Some(ImportBatch {
            batch,
            skip: std::mem::take(&mut skip),
        })
    })
}

impl<B: MessageBus, SB: SuperblockStore> IggyPartition<B, SB> {
    /// Admit a verified migration batch at the current log frontier.
    ///
    /// # Errors
    /// Refuses a closed import, a different partition or a conflicting offset.
    pub async fn on_import_batch(
        &mut self,
        batch: ImportBatch<'_>,
        metadata_op: u64,
        gap: LinkedGap,
        reply: consensus::Sender<Message<ReplyHeader>>,
    ) -> Result<(), LinkedAppendError> {
        if !self.takes_imports() {
            return Err(LinkedAppendError::NotLinked);
        }
        let mut header = batch.batch.header;
        header.base_offset = batch.base_offset();
        let start = self.linked_batch_start(&header, gap)?;
        let request = batch.request(
            self.namespace(),
            self.created_revision(),
            metadata_op,
            start,
        )?;
        self.admit_linked_request(request, Some(reply)).await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
