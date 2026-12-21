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

use std::cell::Cell;
use std::hash::Hasher;
use std::io;

use iggy_binary_protocol::batch::BatchVerifier;
use iggy_binary_protocol::{PrepareHeader, prepare_body_checksum, prepare_body_cover};
use server_common::disk_io::{BLOCK_SIZE, ByteBudget, covering_extent};
use server_common::iobuf::{Frozen, Owned};
use server_common::send_messages::{BatchRef, decode_prepare_slice, decode_prepare_slice_trusted};
use twox_hash::XxHash3_64;

use super::invalid;
use crate::durable_storage::{DIRECT_BYTES_PER_TURN, DurableFile, yield_direct_io};

/// Maximum in-flight segment append bytes per shard. A larger run goes alone.
pub const APPEND_EXTENT_BYTES_MAX: u64 = 64 * 1024 * 1024;

thread_local! {
    static EXTENTS: ByteBudget = ByteBudget::new(APPEND_EXTENT_BYTES_MAX);
    static STATS: Cell<DirectIoStats> = Cell::default();
}

/// Successful segment writes and cache-residency checks on one shard.
#[derive(Clone, Copy, Default)]
pub struct DirectIoStats {
    /// Physical append buffers held by this shard at the time of sampling.
    pub in_flight_bytes: u64,
    /// Aligned write requests.
    pub extents: u64,
    /// Physical bytes, including rewrites and padding.
    pub bytes: u64,
    /// Zeros beyond the logical tail.
    pub padding: u64,
    /// Requests that rewrote an existing partial block.
    pub rewrites: u64,
    /// Unexpected cached pages observed at seal, including pinned clean pages.
    pub cached_pages: u64,
}

impl DirectIoStats {
    /// Drain into the shard's metrics registry on its sampling tick.
    #[must_use]
    pub fn take() -> Self {
        Self {
            in_flight_bytes: EXTENTS.with(ByteBudget::used),
            ..STATS.take()
        }
    }
}

/// Only the tail can carry a partial block between append groups.
/// A rewrite repeats the acknowledged prefix byte for byte. Crash recovery
/// assumes each sector retains either its old bytes or its new bytes.
#[derive(Default)]
pub(super) struct Tail {
    carry: Option<Owned<BLOCK_SIZE>>,
    sealed: bool,
}

impl Tail {
    pub(super) const fn is_sealed(&self) -> bool {
        self.sealed
    }

    pub(super) async fn append<F: DurableFile>(
        &mut self,
        file: &mut F,
        offset: u64,
        bodies: &[Frozen<BLOCK_SIZE>],
    ) -> io::Result<()> {
        let length = bodies.iter().try_fold(0usize, |length, body| {
            length
                .checked_add(body.len())
                .ok_or(io::ErrorKind::InvalidInput)
        })?;
        let (start, skip, extent_len) = covering_extent(offset, length)?;
        let _permit = EXTENTS.with(Clone::clone).acquire(extent_len).await;
        let mut extent = Owned::with_capacity(extent_len);
        if skip != 0 {
            let carry = match self.carry.take() {
                Some(carry) if carry.as_slice().len() != skip => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "partial block length does not match the direct append offset",
                    ));
                }
                Some(carry) => carry,
                None => file.read_aligned(start, BLOCK_SIZE).await?,
            };
            let prefix = carry
                .as_slice()
                .get(..skip)
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            extent.extend_from_slice(prefix);
            self.carry = Some(carry);
        }
        let mut room = DIRECT_BYTES_PER_TURN;
        for body in bodies {
            let mut remaining = body.as_slice();
            while !remaining.is_empty() {
                if room == 0 {
                    yield_direct_io().await;
                    room = DIRECT_BYTES_PER_TURN;
                }
                let (piece, rest) = remaining.split_at(room.min(remaining.len()));
                extent.extend_from_slice(piece);
                room -= piece.len();
                remaining = rest;
            }
        }
        let end = extent.as_slice().len();
        let partial = end % BLOCK_SIZE;
        if partial == 0 {
            self.carry = None;
        } else {
            // The WAL poisons itself on cancellation or a failed write, so the
            // next append can use the copy only after this request succeeds.
            let carry = self
                .carry
                .get_or_insert_with(|| Owned::with_capacity(BLOCK_SIZE));
            carry.truncate(0);
            carry.extend_from_slice(&extent.as_slice()[end - partial..end]);
            extent.extend_from_slice(&[0; BLOCK_SIZE][..extent_len - end]);
        }
        self.sealed = false;
        file.write_aligned(start, extent).await?;
        let mut stats = STATS.get();
        stats.extents += 1;
        stats.bytes += extent_len as u64;
        stats.padding += (extent_len - end) as u64;
        stats.rewrites += u64::from(skip != 0);
        STATS.set(stats);
        Ok(())
    }

    pub(super) async fn seal<F: DurableFile>(&mut self, file: &F, length: u64) -> io::Result<()> {
        let mut cached_pages = file.cached_pages()?;
        if length.is_multiple_of(BLOCK_SIZE as u64) {
            file.sync().await?;
        } else {
            file.truncate_sealed(length).await?;
            // A partial trim itself can populate the last page. Do not count
            // pages that stayed pinned across the trim twice.
            cached_pages = cached_pages.max(file.cached_pages()?);
        }
        if cached_pages > 0 {
            let mut stats = STATS.get();
            stats.cached_pages += cached_pages;
            STATS.set(stats);
            tracing::warn!(
                cached_pages,
                length,
                "sealed direct segment has cached pages"
            );
        }
        self.carry = None;
        self.sealed = true;
        Ok(())
    }
}

pub(super) async fn checksum(bytes: &[u8], direct: bool) -> u64 {
    if !direct || bytes.len() <= DIRECT_BYTES_PER_TURN {
        return XxHash3_64::oneshot(bytes);
    }
    let mut hasher = XxHash3_64::new();
    for (index, chunk) in bytes.chunks(DIRECT_BYTES_PER_TURN).enumerate() {
        if index != 0 {
            yield_direct_io().await;
        }
        hasher.write(chunk);
    }
    hasher.finish()
}

/// [`prepare_body_checksum`] of the prepare `frame`, in turns on a direct file.
pub(super) async fn body_checksum(header: &PrepareHeader, frame: &[u8], direct: bool) -> u128 {
    let (head, rest) = prepare_body_cover(header.operation, frame, header.size);
    if !direct || rest.len() <= DIRECT_BYTES_PER_TURN {
        return prepare_body_checksum(header.operation, frame, header.size);
    }
    let mut hasher = XxHash3_64::new();
    if let Some(head) = head {
        hasher.write(&head);
    }
    for (index, chunk) in rest.chunks(DIRECT_BYTES_PER_TURN).enumerate() {
        if index != 0 {
            yield_direct_io().await;
        }
        hasher.write(chunk);
    }
    u128::from(hasher.finish())
}

pub(super) async fn verify_messages(bytes: &[u8], direct: bool) -> io::Result<()> {
    let mismatch = || invalid("referenced segment message checksum mismatch");
    if !direct || bytes.len() <= DIRECT_BYTES_PER_TURN {
        let _: BatchRef<'_> = decode_prepare_slice(bytes).map_err(|_| mismatch())?;
        return Ok(());
    }
    let batch = decode_prepare_slice_trusted(bytes).map_err(|_| mismatch())?;
    let mut verifier = BatchVerifier::new(&batch.header, batch.blob());
    for end in (DIRECT_BYTES_PER_TURN..batch.blob().len()).step_by(DIRECT_BYTES_PER_TURN) {
        verifier.verify_until(end).map_err(|_| mismatch())?;
        yield_direct_io().await;
    }
    if verifier.finish() != Ok(batch.header.batch_checksum) {
        return Err(mismatch());
    }
    Ok(())
}
