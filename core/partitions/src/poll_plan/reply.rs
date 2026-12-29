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

//! Direct polls retain their byte charge until the transport releases every view.

use std::sync::Arc;

use iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE;
use iggy_binary_protocol::{HEADER_SIZE, MAX_RECORD_SIZE};
use iggy_common::IggyError;
use server_common::MESSAGE_ALIGN;
use server_common::disk_io::BytePermit;
use server_common::iobuf::{Frozen, Owned};
use server_common::poll::{IMMEDIATE_REPLY_BYTES, metrics as poll_metrics};

use super::{PollReadResult, REPLY_COPY_STRIDE, REPLY_TARGET, charge_allocations};
use crate::read_runtime::yield_between_chunks;
use crate::{Fragment, PollFragments};

/// A large copy must run off the pump while its sources and destination are charged.
#[must_use]
pub enum ReservedPollReply {
    /// The owner can validate this selection without further copying.
    Ready(PollReadResult),
    /// The detached task must call [`Self::finish`] before queueing this selection.
    Pack {
        /// Selection whose backing allocations must be released.
        result: PollReadResult,
        /// Charge covering the sources and the packed reply.
        permit: BytePermit,
        /// Charge to keep after releasing the sources.
        packed: usize,
    },
}

impl ReservedPollReply {
    /// Finish an admitted copy before returning to the owner for validation.
    pub async fn finish(self) -> PollReadResult {
        let (mut result, mut permit, packed) = match self {
            Self::Ready(result) => return result,
            Self::Pack {
                result,
                permit,
                packed,
            } => (result, permit, packed),
        };
        let mut records = Owned::<MESSAGE_ALIGN>::with_capacity(result.encoded_bytes());
        let mut room = REPLY_COPY_STRIDE;
        for fragment in std::mem::take(&mut result.fragments) {
            extend_reply(&mut records, fragment.as_slice(), &mut room).await;
        }
        permit.shrink_to(packed);
        poll_metrics::REPLY_PACK_BYTES.update(|bytes| bytes + records.as_slice().len() as u64);
        let mut records = Frozen::from(records);
        records.hold_permit(Arc::new(permit));
        result.fragments.push(Fragment::whole(records));
        result
    }
}

pub async fn extend_reply(records: &mut Owned<MESSAGE_ALIGN>, mut source: &[u8], room: &mut usize) {
    while !source.is_empty() {
        if *room == 0 {
            yield_between_chunks().await;
            *room = REPLY_COPY_STRIDE;
        }
        let (piece, rest) = source.split_at(source.len().min(*room));
        records.extend_from_slice(piece);
        *room -= piece.len();
        source = rest;
    }
}

pub(super) fn header_charge() -> Option<usize> {
    Frozen::<MESSAGE_ALIGN>::allocation_size(HEADER_SIZE + POLL_RESPONSE_HEADER_SIZE)
}

impl PollReadResult {
    /// Memory this result keeps alive, counting every backing allocation once
    /// however many fragments slice it.
    #[must_use]
    pub fn retained_bytes(&self) -> usize {
        self.retained_with_descriptors(self.fragments.capacity())
    }

    fn retained_with_descriptors(&self, descriptors: usize) -> usize {
        descriptors
            .saturating_mul(size_of::<crate::Fragment>())
            .saturating_add(charge_allocations(&self.fragments))
    }

    /// Copy the selection into one exact-size allocation and drop the borrowed
    /// buffers. A reply that slices a few bytes out of segment-sized journal
    /// buffers pins all of them, so the copy trades one pass over the reply for
    /// a charge that tracks the reply itself. Fragment boundaries survive, which
    /// keeps batch framing intact.
    #[must_use]
    pub fn compacted(mut self) -> Self {
        let compacted = self.copy_records();
        let mut start = 0;
        self.fragments = self
            .fragments
            .iter()
            .map(|fragment| {
                let end = start + fragment.len();
                let piece = Fragment::slice(compacted.clone(), start, end);
                start = end;
                piece
            })
            .collect();
        self
    }

    /// Reserve the whole allocation behind each selected range before the
    /// owner commits its offset. If sharing pins too much, one packed buffer
    /// keeps the same record stream without pinning the original allocations.
    ///
    /// # Errors
    /// A busy budget refuses the poll for retry. Malformed batches cannot
    /// be shortened to a valid prefix.
    pub fn reserve_reply(mut self, mut permit: BytePermit) -> Result<ReservedPollReply, IggyError> {
        // One aligned frame head and one unit for control blocks, descriptors
        // and padding leave room for every legal first message.
        const RECORD_BYTES: usize = IMMEDIATE_REPLY_BYTES - 2 * MESSAGE_ALIGN;
        const TARGET_BYTES: usize = REPLY_TARGET - 2 * MESSAGE_ALIGN;
        const _: () = assert!(RECORD_BYTES >= MAX_RECORD_SIZE);
        let head = header_charge().ok_or(IggyError::InvalidSizeBytes)?;
        if self.fragments.is_empty() {
            if self.truncated && self.read_error.is_none() {
                return Err(refused());
            }
            if self.permanent_read_failure().is_none() {
                if !permit.try_resize(head) {
                    return Err(refused());
                }
                record_admission(head, false);
                self.empty_permit = Some(Arc::new(permit));
            }
            return Ok(ReservedPollReply::Ready(self));
        }
        let mut encoded = self.encoded_bytes();
        if encoded > TARGET_BYTES {
            let limit = RECORD_BYTES + POLL_RESPONSE_HEADER_SIZE;
            let (selection, limited) =
                self.limit_bytes(limit, TARGET_BYTES + POLL_RESPONSE_HEADER_SIZE, || false)?;
            self = selection;
            self.truncated |= limited;
            encoded = self.encoded_bytes();
        }
        // The writer prepends a private header even when every inline
        // descriptor already holds a record.
        let descriptors = self.fragments.capacity().max(self.fragments.len() + 1);
        let retained = self
            .retained_with_descriptors(descriptors)
            .saturating_add(head);
        if (retained <= REPLY_TARGET || encoded > TARGET_BYTES) && permit.try_resize(retained) {
            record_admission(retained, self.truncated);
            let permit = Arc::new(permit);
            for fragment in &mut self.fragments {
                fragment.hold_permit(Arc::clone(&permit));
            }
        } else {
            let packed = Frozen::<MESSAGE_ALIGN>::allocation_size(encoded)
                .ok_or(IggyError::InvalidSizeBytes)?
                .saturating_add(size_of::<PollFragments>())
                .saturating_add(head);
            if packed >= retained || !permit.try_resize(packed) {
                return Err(refused());
            }
            if encoded > REPLY_COPY_STRIDE {
                // A suspended copy may outlive the journal entries it borrows.
                // Only a sole reader can exceed the normal budget, by at most
                // one more reply and the split batch header and descriptors.
                const COPY_LIMIT: usize = 2 * IMMEDIATE_REPLY_BYTES + 2 * MESSAGE_ALIGN;
                let sources = retained - head;
                if packed.saturating_add(sources) > COPY_LIMIT || !permit.try_grow(sources, true) {
                    return Err(refused());
                }
                record_admission(packed, self.truncated);
                return Ok(ReservedPollReply::Pack {
                    result: self,
                    permit,
                    packed,
                });
            }
            let mut records = self.copy_records();
            record_admission(packed, self.truncated);
            records.hold_permit(Arc::new(permit));
            self.fragments = smallvec::smallvec![Fragment::whole(records)];
        }
        Ok(ReservedPollReply::Ready(self))
    }

    fn copy_records(&self) -> Frozen<MESSAGE_ALIGN> {
        let mut buffer = Owned::with_capacity(self.encoded_bytes());
        for fragment in &self.fragments {
            buffer.extend_from_slice(fragment.as_slice());
        }
        poll_metrics::REPLY_PACK_BYTES.update(|bytes| bytes + buffer.as_slice().len() as u64);
        buffer.into()
    }
}

fn refused() -> IggyError {
    poll_metrics::REPLY_REFUSALS.update(|count| count + 1);
    IggyError::TransientNotAccepted
}

fn record_admission(charge: usize, truncated: bool) {
    poll_metrics::REPLY_CHARGED_BYTES.update(|bytes| bytes + charge as u64);
    if truncated {
        poll_metrics::REPLY_TRUNCATIONS.update(|count| count + 1);
    }
}
